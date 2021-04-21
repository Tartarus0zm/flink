package org.apache.flink.runtime.executiongraph.failover.flip1;

import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

public class RestartPipelinedApproximateRegionStrategy extends RestartPipelinedRegionStrategy {
	public RestartPipelinedApproximateRegionStrategy(SchedulingTopology topology) {
		super(topology);
	}

	public RestartPipelinedApproximateRegionStrategy(SchedulingTopology topology, ResultPartitionAvailabilityChecker resultPartitionAvailabilityChecker) {
		super(topology, resultPartitionAvailabilityChecker);
	}

	@Override
	public Set<ExecutionVertexID> getTasksNeedingRestart(ExecutionVertexID executionVertexId, Throwable cause) {
		System.out.println("Restart " + executionVertexId);
		return new HashSet<>(Collections.singletonList(executionVertexId));
	}

	public static class Factory implements FailoverStrategy.Factory {

		@Override
		public FailoverStrategy create(
			final SchedulingTopology topology,
			final ResultPartitionAvailabilityChecker resultPartitionAvailabilityChecker) {

			return new RestartPipelinedApproximateRegionStrategy(topology, resultPartitionAvailabilityChecker);
		}
	}
}
