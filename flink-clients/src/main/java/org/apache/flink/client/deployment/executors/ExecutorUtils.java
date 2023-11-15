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

package org.apache.flink.client.deployment.executors;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.dag.Pipeline;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.client.FlinkPipelineTranslationUtil;
import org.apache.flink.client.cli.ExecutionConfigAccessor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.NettyShuffleEnvironmentOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.configuration.UpgradeOptions;
import org.apache.flink.runtime.instance.SlotSharingGroupId;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.IntermediateDataSet;
import org.apache.flink.runtime.jobgraph.JobEdge;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.util.MathUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.StringUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Utility class with method related to job execution.
 */
public class ExecutorUtils {
	private static final Logger LOG = LoggerFactory.getLogger(ExecutorUtils.class);

	private static final String TASK_BALANCE_SCHEDULING = "task-balance";

	/**
	 * Creates the {@link JobGraph} corresponding to the provided {@link Pipeline}.
	 *
	 * @param pipeline the pipeline whose job graph we are computing
	 * @param configuration the configuration with the necessary information such as jars and
	 *                         classpaths to be included, the parallelism of the job and potential
	 *                         savepoint settings used to bootstrap its state.
	 * @return the corresponding {@link JobGraph}.
	 */
	public static JobGraph getJobGraph(@Nonnull final Pipeline pipeline, @Nonnull final Configuration configuration) {
		checkNotNull(pipeline);
		checkNotNull(configuration);

		final ExecutionConfigAccessor executionConfigAccessor = ExecutionConfigAccessor.fromConfiguration(configuration);
		final JobGraph jobGraph = FlinkPipelineTranslationUtil
				.getJobGraph(pipeline, configuration, executionConfigAccessor.getParallelism());

		jobGraph.addJars(executionConfigAccessor.getJars());
		jobGraph.setClasspaths(executionConfigAccessor.getClasspaths());
		jobGraph.setSavepointRestoreSettings(executionConfigAccessor.getSavepointRestoreSettings());

		enrichForUpgrade(jobGraph, configuration);

		return jobGraph;
	}

	private static void enrichForUpgrade(@Nonnull final JobGraph jobGraph,
										 @Nonnull final Configuration configuration) {
		if (UpgradeOptions.VERTEX_UPDATE.equals(configuration.getString(UpgradeOptions.RUNTIME_UPGRADE_TYPE))) {
			JobID jobID = JobID.fromHexString(configuration.getString(UpgradeOptions.RUNTIME_UPGRADE_JOB_ID));
			jobGraph.setJobID(jobID);
			jobGraph.setTargetJobIdToUpgrade(jobID);

			Map<JobVertexID, Tuple2<Integer, Integer>> jobVertexSubtasksToUpgrade = new HashMap<>();
			for (Map.Entry<String, String> entry:
				configuration.getOptional(UpgradeOptions.RUNTIME_UPGRADE_Job_VERTEX_SUBTASK_RANGE)
					.orElse(Collections.emptyMap()).entrySet()) {
				JobVertexID jobVertexID = JobVertexID.fromHexString(entry.getKey());
				Tuple2<Integer, Integer> range = getRange(entry.getValue().trim());
				jobVertexSubtasksToUpgrade.put(jobVertexID, range);
			}
			jobGraph.setJobVertexSubtasksToUpgrade(jobVertexSubtasksToUpgrade);
		}
	}

	/**
	 * Transfer the str to integer range.
	 * @param rangeStr, such as [0-9], [0-10) or 0-9
	 * @return The integer range which include the start and not include the end.
	 */
	public static Tuple2<Integer, Integer> getRange(String rangeStr) {
		if (StringUtils.isNullOrWhitespaceOnly(rangeStr)) {
			throw new IllegalArgumentException("The range is null or empty.");
		}

		rangeStr = rangeStr.trim();
		boolean includeStart = true;
		if (rangeStr.charAt(0) == '[' || rangeStr.charAt(0) == '(') {
			includeStart = rangeStr.charAt(0) == '[';
			rangeStr = rangeStr.substring(1);
		}

		int length = rangeStr.length();
		boolean includeEnd = true;
		if (rangeStr.charAt(length - 1) == ']' || rangeStr.charAt(length - 1) == ')') {
			includeEnd = rangeStr.charAt(length - 1) == ']';
			rangeStr = rangeStr.substring(0, length - 1);
		}

		String[] range = rangeStr.split("-");
		int start = includeStart ? Integer.parseInt(range[0].trim()) : Integer.parseInt(range[0].trim()) + 1;
		int end = includeEnd ? Integer.parseInt(range[1].trim()) : Integer.parseInt(range[1].trim()) - 1;

		Preconditions.checkArgument(start <= end, "The range start shouldn't be bigger than end.");
		return Tuple2.of(start, end + 1);
	}

	public static MemorySize forecastNetworkMemorySizeForTaskManager(
			JobGraph jobGraph, Configuration configuration) {
		final Map<JobVertexID, JobVertex> jobVertices = jobGraph.getTaskVertices();
		final Set<SlotSharingGroup> slotSharingGroups = jobGraph.getSlotSharingGroups();
		final int numSlotsPerTaskManager = configuration.get(TaskManagerOptions.NUM_TASK_SLOTS);
		final String schedulerStrategy = configuration.get(JobManagerOptions.SCHEDULING_STRATEGY);
		final int floatingNetworkBuffersPerGate = configuration.get(NettyShuffleEnvironmentOptions.NETWORK_EXTRA_BUFFERS_PER_GATE);
		final int networkBuffersPerChannel = configuration.get(NettyShuffleEnvironmentOptions.NETWORK_BUFFERS_PER_CHANNEL);

		final Map<JobVertexID, Integer> executionJobVertexBufferNumber =
				internalForecastNetworkMemoryBufferForJobVertex(
						jobGraph, floatingNetworkBuffersPerGate, networkBuffersPerChannel);

		int maxBufferNumberPerSlot =
				internalForecastMaxNetworkMemoryBufferPerSlot(
						executionJobVertexBufferNumber,
						jobVertices,
						slotSharingGroups,
						schedulerStrategy);
		LOG.info(
				"forecast NetworkMemorySize for TaskManager, maxBufferNumberPerSlot: {}, slotNumberPerTaskManager:{},"
						+ " schedulerStrategy: {}.",
				maxBufferNumberPerSlot,
				numSlotsPerTaskManager,
				schedulerStrategy);
		int maxBufferNumberPerTaskManager = maxBufferNumberPerSlot * numSlotsPerTaskManager;
		return new MemorySize(
				configuration.get(TaskManagerOptions.MEMORY_SEGMENT_SIZE).getBytes()
						* maxBufferNumberPerTaskManager);
	}

	private static Map<JobVertexID, Integer> internalForecastNetworkMemoryBufferForJobVertex(
			JobGraph jobGraph, int floatingNetworkBuffersPerGate, int networkBuffersPerChannel) {
		Map<JobVertexID, Integer> executionJobVertexBufferNumber = new HashMap<>();

		for (JobVertex vertex : jobGraph.getVertices()) {
			int inputBufferNumber = 0;
			int outputBufferNumber = 0;

			for (JobEdge inputEdge : vertex.getInputs()) {
				DistributionPattern upstreamDistributionPattern =
						inputEdge.getDistributionPattern();
				int upstreamVertexParallelism =
						inputEdge.getSource().getProducer().getParallelism();
				int inputChannelNumber =
						DistributionPattern.POINTWISE.equals(upstreamDistributionPattern)
								? 1
								: upstreamVertexParallelism;
				inputBufferNumber +=
						inputChannelNumber * networkBuffersPerChannel
								+ floatingNetworkBuffersPerGate;
			}

			for (IntermediateDataSet producedDataSet : vertex.getProducedDataSets()) {
				for (JobEdge consumer : producedDataSet.getConsumers()) {
					DistributionPattern downstreamDistributionPattern =
							consumer.getDistributionPattern();
					int downstreamVertexParallelism = consumer.getTarget().getParallelism();
					int numberOfSubpartitions =
							DistributionPattern.POINTWISE.equals(downstreamDistributionPattern)
									? 1
									: downstreamVertexParallelism;
					outputBufferNumber =
							numberOfSubpartitions * networkBuffersPerChannel
									+ floatingNetworkBuffersPerGate;
				}
			}
			executionJobVertexBufferNumber.put(
					vertex.getID(), inputBufferNumber + outputBufferNumber);
		}
		return executionJobVertexBufferNumber;
	}

	private static int internalForecastMaxNetworkMemoryBufferPerSlot(
			Map<JobVertexID, Integer> executionJobVertexBufferNumber,
			Map<JobVertexID, JobVertex> jobVertices,
			Set<SlotSharingGroup> slotSharingGroups,
			String schedulerStrategy) {
		Map<SlotSharingGroupId, Integer> slotSharingGroupBufferNumber =
				new HashMap<>(slotSharingGroups.size());

		if (TASK_BALANCE_SCHEDULING.equalsIgnoreCase(schedulerStrategy)) {
			for (SlotSharingGroup slotSharingGroup : slotSharingGroups) {
				int maxParallelism = 0;
				int executionNumber = 0;
				for (JobVertexID jobVertexId : slotSharingGroup.getJobVertexIds()) {
					int jobVertexParallelism = jobVertices.get(jobVertexId).getParallelism();
					maxParallelism = Math.max(jobVertexParallelism, maxParallelism);
					executionNumber += jobVertexParallelism;
				}
				int executionNumberPerSlot =
						MathUtils.divideRoundUp(executionNumber, maxParallelism);

				int finalMaxParallelism = maxParallelism;
				Set<JobVertexID> jobVertexWithMaxParallelism =
						executionJobVertexBufferNumber.keySet().stream()
								.filter(
										jobVertexID ->
												jobVertices.get(jobVertexID).getParallelism()
																== finalMaxParallelism
														&& slotSharingGroup
																.getJobVertexIds()
																.contains(jobVertexID))
								.collect(Collectors.toSet());

				int bufferNumberPerSlotBase =
						jobVertexWithMaxParallelism.stream()
								.map(jobVertexID -> executionJobVertexBufferNumber.get(jobVertexID))
								.reduce(0, (x, y) -> x + y);

				int limitSize = executionNumberPerSlot - jobVertexWithMaxParallelism.size();
				if (limitSize < 0){
					LOG.error(
							"internal forecast max Network memory buffer occur logical error,"
									+ "executionNumberPerSlot {} should greater than  jobVertexWithMaxParallelismSize {}.",
							executionNumberPerSlot,
							jobVertexWithMaxParallelism.size());
					limitSize = 0;
				}
				int maxBufferNumberPerSlot =
						executionJobVertexBufferNumber.entrySet().stream()
								.filter(
										(entry) ->
												!jobVertexWithMaxParallelism.contains(
														entry.getKey()))
								.map(entry -> entry.getValue())
								.sorted(Comparator.reverseOrder())
								.limit(limitSize)
								.reduce(bufferNumberPerSlotBase, (x, y) -> x + y);
				slotSharingGroupBufferNumber.put(
						slotSharingGroup.getSlotSharingGroupId(), maxBufferNumberPerSlot);
			}
		} else {
			for (SlotSharingGroup slotSharingGroup : slotSharingGroups) {
				int maxBufferNumberPerSlot = 0;
				for (JobVertexID jobVertexId : slotSharingGroup.getJobVertexIds()) {
					maxBufferNumberPerSlot += executionJobVertexBufferNumber.get(jobVertexId);
				}

				slotSharingGroupBufferNumber.put(
						slotSharingGroup.getSlotSharingGroupId(), maxBufferNumberPerSlot);
			}
		}
		LOG.info(
				"internal forecast max Network memory buffer number PerSlot {}.",
				slotSharingGroupBufferNumber);
		return slotSharingGroupBufferNumber.values().stream()
				.sorted(Comparator.reverseOrder())
				.findFirst()
				.get();
	}
}
