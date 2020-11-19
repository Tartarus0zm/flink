package org.apache.flink.runtime.jobmaster.failover;

import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;

public class ExecutionGraphOperationLog extends OperationLog {
	private final ExecutionVertexID executionVertexID;
	private final ExecutionState executionState;

	public ExecutionGraphOperationLog(ExecutionVertexID executionVertexID, ExecutionState executionState) {
		super(OperationLogType.JOB_MASTER_FAIL_OVER);
		this.executionVertexID = executionVertexID;
		this.executionState = executionState;
	}

	public ExecutionVertexID getExecutionVertexID() {
		return executionVertexID;
	}

	public ExecutionState getExecutionState() {
		return executionState;
	}

	@Override
	public String toString() {
		return "ExecutionGraphOperationLog{" +
			"executionVertexID=" + executionVertexID +
			", executionState=" + executionState +
			'}';
	}
}
