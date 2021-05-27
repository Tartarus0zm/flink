package org.apache.flink.runtime.io.network;

import java.io.Serializable;

/**
 * Connected taskManager information.
 */
public class ConnectionInfo implements Serializable {
	private ConnectionID connectionID;
	private Throwable throwable;

	public ConnectionInfo(ConnectionID connectionID, Throwable throwable) {
		this.connectionID = connectionID;
		this.throwable = throwable;
	}

	public ConnectionID getConnectionID() {
		return connectionID;
	}

	public void setConnectionID(ConnectionID connectionID) {
		this.connectionID = connectionID;
	}

	public Throwable getThrowable() {
		return throwable;
	}

	public void setThrowable(Throwable throwable) {
		this.throwable = throwable;
	}

	@Override
	public String toString() {
		return "ConnectionInfo{" +
			"connectionID=" + connectionID +
			", throwable=" + throwable +
			'}';
	}
}
