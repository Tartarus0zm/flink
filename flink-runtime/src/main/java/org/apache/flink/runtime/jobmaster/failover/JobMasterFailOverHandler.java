/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.jobmaster.failover;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.io.network.partition.ResultPartitionID;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmaster.ExecutionStatusListener;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.util.FlinkRuntimeException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.flink.util.Preconditions.checkArgument;

public class JobMasterFailOverHandler implements Replayable, ExecutionStatusListener {
	static final Logger LOG = LoggerFactory.getLogger(JobMasterFailOverHandler.class);

	private final OperationLogManager operationLogManager;
	private final ExecutionGraph executionGraph;

	private volatile boolean inReconciling;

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
					ExecutionGraphOperationLog operationLog = new ExecutionGraphOperationLog(executionVertexID,
						newExecutionState);
					LOG.debug("Write log {}.", operationLog);
					operationLogManager.writeOpLog(operationLog);
				}
		}
	}

	@Override
	public void replay(OperationLog operationLog) {
		checkArgument(inReconciling && JobStatus.CREATED.equals(executionGraph.getState()),
			"Job is in " + executionGraph.getState() + " while replaying log.");

		if (operationLog instanceof ExecutionGraphOperationLog) {
			ExecutionGraphOperationLog executionGraphOperationLog = (ExecutionGraphOperationLog) operationLog;
			LOG.debug("Replay log is {}.", executionGraphOperationLog);

			JobVertexID jobVertexID = executionGraphOperationLog.getExecutionVertexID().getJobVertexId();
			int subTaskIndex = executionGraphOperationLog.getExecutionVertexID().getSubtaskIndex();
			executionGraph.getJobVertex(jobVertexID).getTaskVertices()[subTaskIndex]
				.recoverStatus(executionGraphOperationLog.getExecutionState());
		} else {
			throw new FlinkRuntimeException("Unsupported operation log " + operationLog);
		}
	}

	public boolean reconcileExecutionVertex(JobVertexID vertexId,
											int subtask,
											ExecutionState state,
											ExecutionAttemptID executionId,
											int attemptNumber,
											long startTimestamp,
											ResultPartitionID[] partitionIds,
											LogicalSlot slot) {
		ExecutionJobVertex ejv = executionGraph.getJobVertex(vertexId);
		if (ejv == null || ejv.getParallelism() <= subtask) {
			LOG.info("Can not find the execution vertex {}_{}, jobName = {}",
				vertexId, subtask, executionGraph.getJobName());
			return false;
		}

		try {
			ExecutionVertex ev = ejv.getTaskVertices()[subtask];
			if (ev.reconcileExecution(state, executionId, attemptNumber, startTimestamp,
				partitionIds, slot)) {
				return true;
			} else {
				return false;
			}
		} catch (Exception e) {
			LOG.info("Fail to reconcile vertex {}_{}, jobName = {}, execption = {}",
				vertexId, subtask, executionGraph.getJobName(), e);
			return false;
		}
	}

	public void enterReconcile() {
		inReconciling = true;
	}

	public void leaveReconcile() {
		inReconciling = false;
	}

	public boolean isInReconciling() {
		return inReconciling;
	}
}
