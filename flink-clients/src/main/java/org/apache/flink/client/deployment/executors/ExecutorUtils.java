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
import org.apache.flink.client.cli.UpgradeOptions;
import org.apache.flink.client.cli.ExecutionConfigAccessor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.ResourceManagerOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.util.MathUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.StringUtils;

import javax.annotation.Nonnull;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Utility class with method related to job execution.
 */
public class ExecutorUtils {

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
}
