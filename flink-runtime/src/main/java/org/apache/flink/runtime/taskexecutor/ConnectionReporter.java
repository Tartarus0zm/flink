package org.apache.flink.runtime.taskexecutor;

import org.apache.flink.runtime.io.network.ConnectionInfo;

import java.util.concurrent.CompletableFuture;

/**
 * Report connectionInfo.
 */
public interface ConnectionReporter {
	CompletableFuture<Void> notifyConnectionChange(ConnectionInfo connectionInfo);
}
