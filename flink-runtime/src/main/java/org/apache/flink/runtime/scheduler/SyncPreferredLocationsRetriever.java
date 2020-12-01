package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;

import java.util.Collection;
import java.util.Set;

/**
 * Component to retrieve the preferred locations of an execution vertex.
 */
@FunctionalInterface
public interface SyncPreferredLocationsRetriever {

	/**
	 * Returns preferred locations of an execution vertex.
	 *
	 * @param executionVertexId id of the execution vertex
	 * @param producersToIgnore producer vertices to ignore when calculating input locations
	 * @return future of preferred locations
	 */
	Collection<TaskManagerLocation> getPreferredLocations(
		ExecutionVertexID executionVertexId,
		Set<ExecutionVertexID> producersToIgnore);
}
