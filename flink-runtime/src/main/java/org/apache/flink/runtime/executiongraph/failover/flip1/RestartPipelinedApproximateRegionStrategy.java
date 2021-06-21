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

package org.apache.flink.runtime.executiongraph.failover.flip1;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.runtime.io.network.netty.exception.ConnectionException;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;
import org.apache.flink.util.RateChecker;

import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Approximate restart strategy will only restart failed task.
 * Multi failed task will call this function multi times.
 * If the task fails to restart maxTaskFailures times in taskFailureInterval, fall back to default region strategy.
 */
public class RestartPipelinedApproximateRegionStrategy extends RestartPipelinedRegionStrategy {
	private final Time taskFailureInterval;
	private final int maxTaskFailures;
	private final Map<ExecutionVertexID, RateChecker> taskFailureChecker;

	public RestartPipelinedApproximateRegionStrategy(SchedulingTopology topology,
													 ResultPartitionAvailabilityChecker resultPartitionAvailabilityChecker,
													 final Configuration configuration) {
		super(topology, resultPartitionAvailabilityChecker);

		this.taskFailureInterval = Time.milliseconds(
			configuration.get(RestartStrategyOptions.APPROXIMATE_RESTART_TASK_FAILURE_INTERVAL).toMillis());
		this.maxTaskFailures = configuration.getInteger(
			RestartStrategyOptions.APPROXIMATE_RESTART_MAX_TASK_FAILURES_PER_INTERVAL);
		this.taskFailureChecker = new ConcurrentHashMap<>();
	}

	// TODO: support dynamic config.
	@Override
	public Set<ExecutionVertexID> getTasksNeedingRestart(ExecutionVertexID executionVertexId, Throwable cause) {
		if (!taskFailureChecker.containsKey(executionVertexId)) {
			taskFailureChecker.put(executionVertexId, new RateChecker(taskFailureInterval, maxTaskFailures));
		}
		boolean onlyRestartCurrentTask = taskFailureChecker.get(executionVertexId).add();

		if (cause instanceof ConnectionException || !onlyRestartCurrentTask) {
			LOG.warn("Unexpected failure for {} times, fall back to standard pipelined region strategy.",
				maxTaskFailures, cause);
			return super.getTasksNeedingRestart(executionVertexId, cause);
		} else {
			return new HashSet<>(Collections.singletonList(executionVertexId));
		}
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
