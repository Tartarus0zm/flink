/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.io.network.netty;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.NettyShuffleEnvironmentOptions;
import org.apache.flink.runtime.io.network.ConnectionID;
import org.apache.flink.runtime.io.network.NetworkClientHandler;
import org.apache.flink.runtime.io.network.PartitionRequestClient;
import org.apache.flink.runtime.io.network.netty.exception.RemoteTransportException;
import org.apache.flink.runtime.io.network.partition.consumer.RemoteInputChannel;
import org.apache.flink.util.ExceptionUtils;

import org.apache.flink.shaded.netty4.io.netty.channel.Channel;
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Factory for {@link NettyPartitionRequestClient} instances.
 *
 * <p>Instances of partition requests clients are shared among several {@link RemoteInputChannel}
 * instances.
 */
class PartitionRequestClientFactory {
    private static final Logger LOG = LoggerFactory.getLogger(PartitionRequestClientFactory.class);

    private final NettyClient nettyClient;

    private final int retryNumber;

    private final int maxNumberOfConnections;

    private final ConcurrentMap<ConnectionID, CompletableFuture<NettyPartitionRequestClient>>
            clients = new ConcurrentHashMap<>();

    private final boolean connectionReuseEnabled;

    private final long connectTimeoutMillis;

    @VisibleForTesting
    PartitionRequestClientFactory(NettyClient nettyClient, boolean connectionReuseEnabled) {
        this(
                nettyClient,
                0,
                1,
                connectionReuseEnabled,
                TimeUnit.SECONDS.toMillis(
                        NettyShuffleEnvironmentOptions.CLIENT_CONNECT_TIMEOUT_SECONDS
                                .defaultValue()));
    }

    @VisibleForTesting
    PartitionRequestClientFactory(
            NettyClient nettyClient,
            int retryNumber,
            int maxNumberOfConnections,
            boolean connectionReuseEnabled) {
        this(
                nettyClient,
                retryNumber,
                maxNumberOfConnections,
                connectionReuseEnabled,
                TimeUnit.SECONDS.toMillis(
                        NettyShuffleEnvironmentOptions.CLIENT_CONNECT_TIMEOUT_SECONDS
                                .defaultValue()));
    }

    PartitionRequestClientFactory(
            NettyClient nettyClient,
            int retryNumber,
            int maxNumberOfConnections,
            boolean connectionReuseEnabled,
            long connectTimeoutMillis) {
        this.nettyClient = nettyClient;
        this.retryNumber = retryNumber;
        this.maxNumberOfConnections = maxNumberOfConnections;
        this.connectionReuseEnabled = connectionReuseEnabled;
        this.connectTimeoutMillis = connectTimeoutMillis;
    }

    /**
     * Atomically establishes a TCP connection to the given remote address and creates a {@link
     * NettyPartitionRequestClient} instance for this connection.
     */
    NettyPartitionRequestClient createPartitionRequestClient(ConnectionID connectionId)
            throws IOException, InterruptedException {
        // We map the input ConnectionID to a new value to restrict the number of tcp connections
        connectionId =
                new ConnectionID(
                        connectionId.getResourceID(),
                        connectionId.getAddress(),
                        connectionId.getConnectionIndex() % maxNumberOfConnections);
        while (true) {
            final CompletableFuture<NettyPartitionRequestClient> newClientFuture =
                    new CompletableFuture<>();

            final CompletableFuture<NettyPartitionRequestClient> clientFuture =
                    clients.putIfAbsent(connectionId, newClientFuture);

            final NettyPartitionRequestClient client;

            if (clientFuture == null) {
                try {
                    client = connectWithRetries(connectionId);
                } catch (Throwable e) {
                    newClientFuture.completeExceptionally(
                            new IOException("Could not create Netty client.", e));
                    clients.remove(connectionId, newClientFuture);
                    throw e;
                }

                newClientFuture.complete(client);
            } else {
                try {
                    client = clientFuture.get();
                } catch (ExecutionException e) {
                    ExceptionUtils.rethrowIOException(ExceptionUtils.stripExecutionException(e));
                    return null;
                }
            }

            // Make sure to increment the reference count before handing a client
            // out to ensure correct bookkeeping for channel closing.
            if (client.validateClientAndIncrementReferenceCounter()) {
                return client;
            } else if (client.canBeDisposed()) {
                client.closeConnection();
            } else {
                destroyPartitionRequestClient(connectionId, client);
            }
        }
    }

    public boolean isConnectionReuseEnabled() {
        return connectionReuseEnabled;
    }

    private NettyPartitionRequestClient connectWithRetries(ConnectionID connectionId)
            throws InterruptedException, RemoteTransportException {
        int tried = 0;
        while (true) {
            try {
                return connect(connectionId);
            } catch (RemoteTransportException e) {
                tried++;
                if (tried > retryNumber) {
                    LOG.warn("Failed to connect to {}. Giving up.", connectionId.getAddress(), e);
                    throw e;
                } else {
                    LOG.warn(
                            "Failed {} times to connect to {}. Retrying.",
                            tried,
                            connectionId.getAddress(),
                            e);
                }
            }
        }
    }

    /**
     * Creates a RemoteTransportException for connection failures.
     *
     * @param connectionId the connection ID
     * @param message additional message describing the failure context
     * @param cause the underlying cause, or null if timeout
     * @return a RemoteTransportException with detailed connection information
     */
    private RemoteTransportException createConnectionException(
            ConnectionID connectionId, String message, Throwable cause) {
        String fullMessage =
                message
                        + " remote task manager '"
                        + connectionId.getAddress()
                        + " [ "
                        + connectionId.getResourceID().getStringWithMetadata()
                        + " ] "
                        + "'. This might indicate that the remote task manager has been lost.";
        return new RemoteTransportException(
                fullMessage, connectionId.getAddress(), connectionId, cause);
    }

    /**
     * Cleanup resources associated with a ChannelFuture.
     *
     * <p>This method attempts to cancel the future and close any associated channel. It handles
     * UnsupportedOperationException for ChannelFuture implementations that don't support
     * cancellation.
     *
     * @param channelFuture the ChannelFuture to cleanup, or null to skip cleanup
     */
    private void cleanupChannelFuture(ChannelFuture channelFuture) {
        if (channelFuture == null) {
            return;
        }

        // Attempt to mark the future as cancelled. Note: for most Netty ChannelFuture
        // implementations (e.g. DefaultPromise), cancel() only changes the future's state but
        // cannot truly abort an in-progress IO operation. The channel.close() call below is the
        // actual resource cleanup.
        try {
            channelFuture.cancel(true);
        } catch (UnsupportedOperationException e) {
            LOG.debug("ChannelFuture does not support cancellation", e);
        }

        // If channel was created, close it to release socket resources
        try {
            Channel channel = channelFuture.channel();
            if (channel != null && channel.isOpen()) {
                channel.close();
            }
        } catch (Exception e) {
            LOG.debug("Failed to close channel", e);
        }
    }

    private NettyPartitionRequestClient connect(ConnectionID connectionId)
            throws RemoteTransportException, InterruptedException {
        // Note on two-level timeout control:
        //   1. Netty bootstrap's CONNECT_TIMEOUT_MILLIS (set via NettyClient) guards the OS-level
        //      TCP connect() syscall — it fires when the network handshake itself times out.
        //   2. The await(connectTimeoutMillis, ...) below guards the application-level wait for
        //      the ChannelFuture to complete, which additionally covers Netty EventLoop thread
        //      starvation scenarios where TCP connect succeeds but the EventLoop cannot process
        //      the registration event in time.
        //   Both use the same configured value (taskmanager.network.netty.client.connectTimeoutSec,
        //   stored here as connectTimeoutMillis in ms).
        ChannelFuture channelFuture = null;
        try {
            channelFuture = nettyClient.connect(connectionId.getAddress());

            // Wait for the connection to be established with timeout (application-level guard)
            boolean success = channelFuture.await(connectTimeoutMillis, TimeUnit.MILLISECONDS);

            if (!success) {
                // Timeout occurred - cleanup resources before throwing exception
                LOG.debug(
                        "Connection to {} timed out after {}ms. isDone={}, isCancelled={}",
                        connectionId.getAddress(),
                        connectTimeoutMillis,
                        channelFuture.isDone(),
                        channelFuture.isCancelled());

                cleanupChannelFuture(channelFuture);

                throw createConnectionException(
                        connectionId,
                        "Timeout (" + connectTimeoutMillis + "ms) waiting for connection to",
                        null);
            }

            // Check if the connection failed
            if (!channelFuture.isSuccess()) {
                throw createConnectionException(
                        connectionId, "Connecting to", channelFuture.cause());
            }

            Channel channel = channelFuture.channel();
            NetworkClientHandler clientHandler = channel.pipeline().get(NetworkClientHandler.class);
            return new NettyPartitionRequestClient(channel, clientHandler, connectionId, this);
        } catch (InterruptedException e) {
            // Cleanup on interrupt
            cleanupChannelFuture(channelFuture);
            throw e;
        } catch (RemoteTransportException e) {
            throw e;
        } catch (Exception e) {
            throw createConnectionException(connectionId, "Connecting to", e);
        }
    }

    void closeOpenChannelConnections(ConnectionID connectionId) {
        CompletableFuture<NettyPartitionRequestClient> entry = clients.get(connectionId);

        if (entry != null && !entry.isDone()) {
            entry.thenAccept(
                    client -> {
                        if (client.canBeDisposed()) {
                            clients.remove(connectionId, entry);
                        }
                    });
        }
    }

    int getNumberOfActiveClients() {
        return clients.size();
    }

    /** Removes the client for the given {@link ConnectionID}. */
    void destroyPartitionRequestClient(ConnectionID connectionId, PartitionRequestClient client) {
        final CompletableFuture<NettyPartitionRequestClient> future = clients.get(connectionId);
        if (future != null && future.isDone()) {
            future.thenAccept(
                    futureClient -> {
                        if (client.equals(futureClient)) {
                            clients.remove(connectionId, future);
                        }
                    });
        }
    }
}
