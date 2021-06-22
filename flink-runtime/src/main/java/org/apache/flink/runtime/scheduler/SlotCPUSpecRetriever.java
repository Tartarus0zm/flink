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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.api.common.resources.CPUResource;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.util.JsonUtil;
import org.apache.flink.util.HttpUtil;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 *  Computes a physical slot ResourceProfile for a ExecutionSlotSharingGroup.
 */
public class SlotCPUSpecRetriever {

	private static final Logger LOG = LoggerFactory.getLogger(SlotCPUSpecRetriever.class);

	private static final String SLOT_KEY = "slot";
	private static final String DEFAULT_PARALLELISM_KEY = "defaultParallelism";

	private final int defaultParallelism;
	private final int numSlotsPerTaskManager;
	private final double defaultCpu;

	private final String qingtengRunnerRestDomain;
	private final String cluster;
	private final String appName;

	/*
	 * taskId and subIndex to cpu mapping including three kinds of elements
	 * 1. key: ${taskId + subIndex}, value: ${cpu}
	 * 2. key: slot, value: ${the number of slot}
	 * 3. key: defaultParallelism, value: ${parallelism}
	 */
	private final Map<String, Double> taskIdAndSubIndexToCpu;
	private final boolean useCpuProfile;

	public SlotCPUSpecRetriever(JobGraph jobGraph,
			String qingtengRunnerRestDomain,
			String cluster,
			String appName,
			String envCpu,
			int defaultParallelism,
			int numSlotsPerTaskManager) {
		checkArgument(defaultParallelism > 0, "defaultParallelism must be greater than 0");
		checkArgument(numSlotsPerTaskManager > 0, "numSlotsPerTaskManager must be greater than 0");

		this.qingtengRunnerRestDomain = checkNotNull(qingtengRunnerRestDomain);
		this.cluster = checkNotNull(cluster);
		this.appName = checkNotNull(appName);
		this.defaultParallelism = defaultParallelism;
		this.numSlotsPerTaskManager = numSlotsPerTaskManager;
		this.taskIdAndSubIndexToCpu = getTaskIdAndSubIndexToCpuMapping();
		this.defaultCpu = Double.parseDouble(checkNotNull(envCpu));
		checkArgument(Double.compare(defaultCpu, 0.0) > 0, "defaultCpu must be greater than 0.0");
		this.useCpuProfile = checkCpuProfileValid(jobGraph);

		LOG.info("SlotCPUSpecRetriever got defaultParallelism: {}, numSlotsPerTaskManager: {}, defaultCpu: {}, useCpuProfile: {}",
			defaultParallelism, numSlotsPerTaskManager, defaultCpu, useCpuProfile);
	}

	private Map<String, Double> getTaskIdAndSubIndexToCpuMapping() {
		Map<String, Double> taskIdAndSubIndexToCpu = new HashMap<>();
		try {
			String result = HttpUtil.sendGet(qingtengRunnerRestDomain,
				"/appContainerCpuProfile?cluster=" + cluster + "&appName=" + appName);
			taskIdAndSubIndexToCpu = JsonUtil.parseTaskIdAndSubtaskIndexToCpuMapping(result);

			LOG.debug("Get taskId and subIndex to CPU mapping domain {} cluster {} appName {} result {}",
				qingtengRunnerRestDomain, cluster, appName, taskIdAndSubIndexToCpu);
		} catch (Throwable t) {
			LOG.warn("Get taskId and subIndex to CPU mapping got Exception", t);
		}

		if (taskIdAndSubIndexToCpu.isEmpty()) {
			LOG.warn("taskId and subIndex to CPU mapping is empty.");
		}

		return taskIdAndSubIndexToCpu;
	}

	public ResourceProfile getPhysicalSlotResourceProfile(ExecutionSlotSharingGroup executionSlotSharingGroup) {
		ExecutionVertexID executionVertexID = executionSlotSharingGroup.getExecutionVertexIds().iterator().next();

		double targetCpu = computeTargetCpu(executionVertexID);
		targetCpu = isTargetCpuValid(targetCpu) ? targetCpu : defaultCpu;

		return ResourceProfile.fromResources(
			new CPUResource(targetCpu).divide(numSlotsPerTaskManager), 0);
	}

	private double computeTargetCpu(ExecutionVertexID executionVertexID) {
		if (!useCpuProfile || executionVertexID == null) {
			return defaultCpu;
		}

		String taskIdAndSubIndex = executionVertexID.getJobVertexId().toString() + ":" + executionVertexID.getSubtaskIndex();

		// TODO: adapt to decimal cpu resource
//		LOG.info("taskIdAndSubIndex cpu: {}", new BigDecimal(taskIdAndSubIndexToCpu.getOrDefault(taskIdAndSubIndex, defaultCpu))
//			.setScale(1, BigDecimal.ROUND_UP).doubleValue());

		return new BigDecimal(taskIdAndSubIndexToCpu.getOrDefault(taskIdAndSubIndex, defaultCpu))
			.setScale(0, BigDecimal.ROUND_UP)
			.doubleValue();
	}

	private boolean isTargetCpuValid(double targetCpu) {
		return targetCpu > 0 && Double.compare(targetCpu, defaultCpu) < 0;
	}

	private boolean isCpuProfileValid() {
		return taskIdAndSubIndexToCpu != null &&
			!taskIdAndSubIndexToCpu.isEmpty() &&
			taskIdAndSubIndexToCpu.containsKey(SLOT_KEY) &&
			taskIdAndSubIndexToCpu.get(SLOT_KEY).intValue() == numSlotsPerTaskManager &&
			taskIdAndSubIndexToCpu.containsKey(DEFAULT_PARALLELISM_KEY) &&
			taskIdAndSubIndexToCpu.get(DEFAULT_PARALLELISM_KEY).intValue() == defaultParallelism;
	}

	private boolean checkCpuProfileValid(JobGraph jobGraph) {
		// The number of slot and default parallelism should not change compared with the past
		if (!isCpuProfileValid()) {
			LOG.warn("CPU profile is invalid");
			return false;
		}

		// jobGraph or jobVertex's parallelism should not change compared with the past
		Map<String, Integer> taskToParallelism = taskIdAndSubIndexToCpu.keySet().stream()
				.filter(taskIdAndSubIndex -> taskIdAndSubIndex.split(":").length == 2)
				.map(taskIdAndSubIndex -> taskIdAndSubIndex.split(":")[0])
				.collect(Collectors.groupingBy(Function.identity(), Collectors.summingInt(e -> 1)));

		for (JobVertex jobVertex : jobGraph.getVertices()) {
			String jobVertexId = jobVertex.getID().toString();
			if (!taskToParallelism.containsKey(jobVertexId) ||
				taskToParallelism.get(jobVertexId) != jobVertex.getParallelism()) {
				LOG.warn("Job vertex is invalid for {}", jobVertex);
				return false;
			}
		}

		return true;
	}
}
