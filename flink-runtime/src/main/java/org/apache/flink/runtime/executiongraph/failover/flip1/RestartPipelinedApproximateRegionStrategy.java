package org.apache.flink.runtime.executiongraph.failover.flip1;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.runtime.io.network.netty.exception.ConnectionException;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;

import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.flink.util.Preconditions.checkArgument;

public class RestartPipelinedApproximateRegionStrategy extends RestartPipelinedRegionStrategy {
	private final long windowSize;
	private final int maxFailNum;
	private final Map<ExecutionVertexID, Integer> executionVertexFailNum;
	private long lastWindow;

	public RestartPipelinedApproximateRegionStrategy(SchedulingTopology topology,
													 ResultPartitionAvailabilityChecker resultPartitionAvailabilityChecker,
													 final Configuration configuration) {
		super(topology, resultPartitionAvailabilityChecker);

		checkArgument(configuration.getLong(JobManagerOptions.APPROXIMATE_FAILOVER_INTERVAL_SEC) > 0);
		this.windowSize = configuration.getLong(JobManagerOptions.APPROXIMATE_FAILOVER_INTERVAL_SEC) * 1000;

		checkArgument(configuration.getInteger(JobManagerOptions.APPROXIMATE_FAILOVER_INTERVAL_MAX_VERTEX_FAIL_NUM) >= 0);
		this.maxFailNum = configuration.getInteger(JobManagerOptions.APPROXIMATE_FAILOVER_INTERVAL_MAX_VERTEX_FAIL_NUM);

		this.executionVertexFailNum = new ConcurrentHashMap<>();
		this.lastWindow = getWindowStart(System.currentTimeMillis());
	}

	@Override
	public Set<ExecutionVertexID> getTasksNeedingRestart(ExecutionVertexID executionVertexId, Throwable cause) {
		calculateFailures(executionVertexId);

		if (cause instanceof ConnectionException || executionVertexFailNum.get(executionVertexId) > maxFailNum) {
			LOG.warn("Unexpected failure for {} times, fall back to region strategy.",
				executionVertexFailNum.get(executionVertexId), cause);
			return super.getTasksNeedingRestart(executionVertexId, cause);
		} else {
			return new HashSet<>(Collections.singletonList(executionVertexId));
		}
	}

	private void calculateFailures(ExecutionVertexID executionVertexId) {
		long currentTime = System.currentTimeMillis();
		long currentWindow = getWindowStart(currentTime);
		if (currentWindow != lastWindow) {
			lastWindow = currentWindow;
			executionVertexFailNum.put(executionVertexId, 1);
		} else {
			executionVertexFailNum.put(executionVertexId, 1 + executionVertexFailNum.getOrDefault(executionVertexId, 0));
		}
	}

	private long getWindowStart(long timestamp) {
		return timestamp - (timestamp + windowSize) % windowSize;
	}

	public static class Factory implements FailoverStrategy.Factory {
		@Override
		public FailoverStrategy create(
			final SchedulingTopology topology,
			final ResultPartitionAvailabilityChecker resultPartitionAvailabilityChecker,
			final Configuration configuration) {

			return new RestartPipelinedApproximateRegionStrategy(topology,
				resultPartitionAvailabilityChecker, configuration);
		}
	}
}
