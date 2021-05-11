package org.apache.flink.runtime.io.network;

import org.apache.flink.runtime.io.network.partition.ResultPartitionID;

import java.io.Serializable;

public class ConnectionInfo implements Serializable {
	private ConnectionID connectionID;
	private ResultPartitionID partitionId;
	private String errorInfo;

	public ConnectionInfo(ConnectionID connectionID, ResultPartitionID partitionId, String errorInfo) {
		this.connectionID = connectionID;
		this.partitionId = partitionId;
		this.errorInfo = errorInfo;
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

	public String getErrorInfo() {
		return errorInfo;
	}

	public void setErrorInfo(String errorInfo) {
		this.errorInfo = errorInfo;
	}
}
