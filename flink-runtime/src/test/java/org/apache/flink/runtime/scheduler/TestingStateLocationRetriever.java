package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Implementation of {@link StateLocationRetriever} for test purposes.
 */
class TestingStateLocationRetriever implements StateLocationRetriever {

	private final Map<ExecutionVertexID, TaskManagerLocation> stateLocations = new HashMap<>();

	@Override
	public Optional<TaskManagerLocation> getStateLocation(final ExecutionVertexID executionVertexId) {
		return Optional.ofNullable(stateLocations.get(executionVertexId));
	}

	void setStateLocation(final ExecutionVertexID executionVertexId, final TaskManagerLocation location) {
		stateLocations.put(executionVertexId, location);
	}
}
