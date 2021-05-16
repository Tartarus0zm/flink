package org.apache.flink.runtime.io.network.netty.exception;

/**
 * Wrapper for common connection exception.
 * It is hard to adjust which side is error so that total job recovery is needed.
 */
public class ConnectionException extends Exception {
	public ConnectionException(Throwable cause) {
		super(cause);
	}
}
