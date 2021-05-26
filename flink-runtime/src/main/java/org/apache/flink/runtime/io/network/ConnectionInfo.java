package org.apache.flink.runtime.io.network;

import org.apache.flink.runtime.io.network.partition.ResultPartitionID;

import java.io.Serializable;

/**
 * Connected taskManager information.
 */
public class ConnectionInfo implements Serializable {
	private ConnectionID connectionID;
	private ResultPartitionID partitionId;
	private Throwable throwable;

	public ConnectionInfo(ConnectionID connectionID, ResultPartitionID partitionId, Throwable throwable) {
		this.connectionID = connectionID;
		this.partitionId = partitionId;
		this.throwable = throwable;
	}

	public ConnectionID getConnectionID() {
		return connectionID;
	}

	public void setConnectionID(ConnectionID connectionID) {
		this.connectionID = connectionID;
	}

	public ResultPartitionID getPartitionId() {
		return partitionId;
	}

	public void setPartitionId(ResultPartitionID partitionId) {
		this.partitionId = partitionId;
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
			", partitionId=" + partitionId +
			", throwable=" + throwable +
			'}';
	}
}
