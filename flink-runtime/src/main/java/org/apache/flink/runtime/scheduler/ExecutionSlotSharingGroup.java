package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/**
 * Represents execution vertices that will run the same shared slot.
 */
class ExecutionSlotSharingGroup {

	private final Set<ExecutionVertexID> executionVertexIds;

	ExecutionSlotSharingGroup() {
		this.executionVertexIds = new HashSet<>();
	}

	void addVertex(final ExecutionVertexID executionVertexId) {
		executionVertexIds.add(executionVertexId);
	}

	Set<ExecutionVertexID> getExecutionVertexIds() {
		return Collections.unmodifiableSet(executionVertexIds);
	}
}
