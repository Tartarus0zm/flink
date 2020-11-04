package org.apache.flink.runtime.jobmaster.failover;

import java.io.Serializable;

public abstract class OperationLog implements Serializable {
	private final OperationLogType type;

	public OperationLog(OperationLogType type) {
		this.type = type;
	}

	public OperationLogType getType() {
		return type;
	}
}
