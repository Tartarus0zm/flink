package org.apache.flink.runtime.taskexecutor;

import org.apache.flink.core.io.InputSplit;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.io.network.partition.ResultPartitionID;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.taskexecutor.slot.SlotOffer;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

public class TaskExecutionStatus implements Serializable {
	private static final long serialVersionUID = 1L;

	private final ExecutionState executionState;
	private final int attemptNumber;
	private final long createTimestamp;
	private final JobVertexID jobVertexID;
	private final int indexOfSubtask;
	private final ExecutionAttemptID executionAttemptID;
	private final ResultPartitionID[] resultPartitionIDs;
	private final boolean[] resultPartitionsConsumable;
	private final Map<OperatorID, List<InputSplit>> assignedInputSplits;
	private final SlotOffer boundSlot;

	public TaskExecutionStatus(ExecutionState executionState, int attemptNumber, long createTimestamp,
							   JobVertexID jobVertexID, int indexOfSubtask, ExecutionAttemptID executionAttemptID,
							   ResultPartitionID[] resultPartitionIDs, boolean[] resultPartitionsConsumable,
							   Map<OperatorID, List<InputSplit>> assignedInputSplits, SlotOffer boundSlot) {
		this.executionState = executionState;
		this.attemptNumber = attemptNumber;
		this.createTimestamp = createTimestamp;
		this.jobVertexID = jobVertexID;
		this.indexOfSubtask = indexOfSubtask;
		this.executionAttemptID = executionAttemptID;
		this.resultPartitionIDs = resultPartitionIDs;
		this.resultPartitionsConsumable = resultPartitionsConsumable;
		this.assignedInputSplits = assignedInputSplits;
		this.boundSlot = boundSlot;
	}

	public ExecutionState getExecutionState() {
		return executionState;
	}

	public int getAttemptNumber() {
		return attemptNumber;
	}

	public long getCreateTimestamp() {
		return createTimestamp;
	}

	public JobVertexID getJobVertexID() {
		return jobVertexID;
	}

	public int getIndexOfSubtask() {
		return indexOfSubtask;
	}

	public ExecutionAttemptID getExecutionAttemptID() {
		return executionAttemptID;
	}

	public ResultPartitionID[] getResultPartitionIDs() {
		return resultPartitionIDs;
	}

	public boolean[] getResultPartitionsConsumable() {
		return resultPartitionsConsumable;
	}

	public Map<OperatorID, List<InputSplit>> getAssignedInputSplits() {
		return assignedInputSplits;
	}

	public SlotOffer getBoundSlot() {
		return boundSlot;
	}
}
