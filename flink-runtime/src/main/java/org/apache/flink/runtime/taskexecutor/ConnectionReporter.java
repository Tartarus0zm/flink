package org.apache.flink.runtime.taskexecutor;

import org.apache.flink.runtime.io.network.ConnectionInfo;
import org.apache.flink.runtime.messages.Acknowledge;

import java.util.concurrent.CompletableFuture;

/**
 * Report connectionInfo.
 */
public interface ConnectionReporter {
	CompletableFuture<Acknowledge> notifyConnectionChange(ConnectionInfo connectionInfo);
}
