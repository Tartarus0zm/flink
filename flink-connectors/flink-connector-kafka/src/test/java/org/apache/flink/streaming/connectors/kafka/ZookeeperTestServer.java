/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.connectors.kafka;

import org.apache.flink.util.IOUtils;

import org.apache.curator.test.TestingServer;

import java.io.File;
import java.util.UUID;

import static org.apache.flink.testutils.junit.RetryRule.LOG;
import static org.apache.flink.util.Preconditions.checkState;

/** A embedded zookeeper server for testing. */
class ZookeeperTestServer {
    private final TestingServer server;
    private final File rootPath;
    private volatile boolean running;

    ZookeeperTestServer() throws Exception {
        this.rootPath =
                new File(System.getProperty("java.io.tmpdir"), "zookeeper-" + UUID.randomUUID());
        this.server = new TestingServer(-1, rootPath);
        this.running = false;
    }

    String getConnectionString() {
        return server.getConnectString();
    }

    void start() throws Exception {
        checkState(!running, "The zookeeper server is already running.");
        server.start();
        running = true;
        LOG.info(
                "Successfully start the zookeeper server, port: {}, path: {}.",
                server.getPort(),
                rootPath);
    }

    void stop() {
        if (!running) {
            return;
        }
        LOG.info("Stopping the zookeeper server...");
        running = false;
        try {
            server.close();
        } catch (Exception e) {
            LOG.warn("Could not properly stop the zookeeper server.", e);
        }
        try {
            IOUtils.deleteFilesRecursively(rootPath.toPath());
        } catch (Exception e) {
            LOG.warn("Could not properly delete the path {}.", rootPath, e);
        }
    }
}
