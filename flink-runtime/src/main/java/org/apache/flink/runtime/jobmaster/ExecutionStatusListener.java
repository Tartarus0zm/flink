package org.apache.flink.runtime.jobmaster;

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.jobgraph.JobVertexID;

public interface ExecutionStatusListener {
	void executionStatusChanged(
		JobID jobID,
		JobVertexID jobVertexID,
		String taskName,
		int totalNumberOfSubTasks,
		int subtaskIndex,
		ExecutionAttemptID executionAttemptID,
		ExecutionState newExecutionState,
		long timestamp,
		String optionalMessage);
}
