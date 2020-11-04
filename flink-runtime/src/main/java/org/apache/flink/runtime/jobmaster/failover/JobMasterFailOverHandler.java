package org.apache.flink.runtime.jobmaster.failover;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmaster.ExecutionStatusListener;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.util.FlinkRuntimeException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.flink.util.Preconditions.checkArgument;

public class JobMasterFailOverHandler implements Replayable, ExecutionStatusListener {
	static final Logger LOG = LoggerFactory.getLogger(JobMasterFailOverHandler.class);

	private final OperationLogManager operationLogManager;
	private final ExecutionGraph executionGraph;

	private volatile boolean isReconciling;

	public JobMasterFailOverHandler(OperationLogManager operationLogManager, ExecutionGraph executionGraph) {
		this.operationLogManager = operationLogManager;
		this.executionGraph = executionGraph;
	}

	@Override
	public void executionStatusChanged(JobID jobID, JobVertexID jobVertexID, String taskName, int totalNumberOfSubTasks,
									   int subtaskIndex, ExecutionAttemptID executionAttemptID,
									   ExecutionState newExecutionState, long timestamp, String optionalMessage) {
		ExecutionVertexID executionVertexID = new ExecutionVertexID(jobVertexID, subtaskIndex);
		switch (newExecutionState) {
			case RUNNING:
			case DEPLOYING:
				if (!operationLogManager.isReplaying()) {
					operationLogManager.writeOpLog(new ExecutionGraphOperationLog(executionVertexID, newExecutionState));
				}
		}
	}

	@Override
	public void replay(OperationLog operationLog) {
		checkArgument(isReconciling && JobStatus.CREATED.equals(executionGraph.getState()),
			"Job is in " + executionGraph.getState() + " while replaying log.");

		if (operationLog instanceof ExecutionGraphOperationLog) {
			ExecutionGraphOperationLog executionGraphOperationLog = (ExecutionGraphOperationLog) operationLog;
			JobVertexID jobVertexID = executionGraphOperationLog.getExecutionVertexID().getJobVertexId();
			int subTaskIndex = executionGraphOperationLog.getExecutionVertexID().getSubtaskIndex();
			executionGraph.getJobVertex(jobVertexID).getTaskVertices()[subTaskIndex]
				.recoverStatus(executionGraphOperationLog.getExecutionState());
		} else {
			throw new FlinkRuntimeException("Unsupported operation log " + operationLog);
		}
	}
}
