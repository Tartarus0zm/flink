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

package org.apache.flink.client.cli;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.configuration.UpgradeOptions;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.MalformedURLException;
import java.net.URL;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Accessor that exposes config settings that are relevant for execution from an underlying {@link Configuration}.
 */
@Internal
public class ExecutionConfigAccessor {

	private static final Logger LOG = LoggerFactory.getLogger(ExecutionConfigAccessor.class);

	private final Configuration configuration;

	private ExecutionConfigAccessor(final Configuration configuration) {
		this.configuration = checkNotNull(configuration);
	}

	/**
	 * Creates an {@link ExecutionConfigAccessor} based on the provided {@link Configuration}.
	 */
	public static ExecutionConfigAccessor fromConfiguration(final Configuration configuration) {
		return new ExecutionConfigAccessor(checkNotNull(configuration));
	}

	/**
	 * Creates an {@link ExecutionConfigAccessor} based on the provided {@link ProgramOptions} as provided by the user through the CLI.
	 */
	public static ExecutionConfigAccessor fromProgramOptions(final ProgramOptions options, final List<URL> jobJars) {
		checkNotNull(options);
		checkNotNull(jobJars);

		final Configuration configuration = new Configuration(false);

		if (options.getParallelism() != ExecutionConfig.PARALLELISM_DEFAULT) {
			configuration.setInteger(CoreOptions.DEFAULT_PARALLELISM, options.getParallelism());
		}

		configuration.setBoolean(DeploymentOptions.ATTACHED, !options.getDetachedMode());
		configuration.setBoolean(DeploymentOptions.SHUTDOWN_IF_ATTACHED, options.isShutdownOnAttachedExit());
		configuration.setBoolean(CoreOptions.DOWNGRADE_RECOVERY, options.isDowngradeRecovery());

		ConfigUtils.encodeCollectionToConfig(configuration, PipelineOptions.CLASSPATHS, options.getClasspaths(), URL::toString);
		ConfigUtils.encodeCollectionToConfig(configuration, PipelineOptions.JARS, jobJars, URL::toString);

		SavepointRestoreSettings.toConfiguration(options.getSavepointRestoreSettings(), configuration);

		if (options instanceof UpgradedProgramOptions) {
			UpgradedProgramOptions upgradedProgramOptions = (UpgradedProgramOptions) options;
			configuration.setString("yarn.per-job-cluster.include-user-jar", "DISABLED");
			configuration.setString(UpgradeOptions.RUNTIME_UPGRADE_TYPE, upgradedProgramOptions.getType());
			configuration.setString(UpgradeOptions.RUNTIME_UPGRADE_JOB_ID, upgradedProgramOptions.getJobId());

			Map<String, String> range = new HashMap<>();
			for (String kv: upgradedProgramOptions.getTaskRange().split(",")) {
				String[] subtasks = kv.split(":");
				range.put(subtasks[0], subtasks[1]);
			}
			configuration.set(UpgradeOptions.RUNTIME_UPGRADE_Job_VERTEX_SUBTASK_RANGE, range);
		}

		return new ExecutionConfigAccessor(configuration);
	}

	public Configuration applyToConfiguration(final Configuration baseConfiguration) {
		baseConfiguration.addAll(configuration);
		return baseConfiguration;
	}

	public List<URL> getJars() {
		return decodeUrlList(configuration, PipelineOptions.JARS);
	}

	public List<URL> getClasspaths() {
		return decodeUrlList(configuration, PipelineOptions.CLASSPATHS);
	}

	private List<URL> decodeUrlList(final Configuration configuration, final ConfigOption<List<String>> configOption) {
		final List<String> hdfsJars = configuration.get(TaskManagerOptions.HDFS_JARS);
		return ConfigUtils.decodeListFromConfig(configuration, configOption, url -> {
			try {
				if (hdfsJars == null || !hdfsJars.contains(url)) {
					return new URL(url);
				}
				LOG.warn("Don't need to add {} to the classpaths", url);
				return null;
			} catch (MalformedURLException e) {
				throw new IllegalArgumentException("Invalid URL", e);
			}
		});
	}

	public int getParallelism() {
		return  configuration.getInteger(CoreOptions.DEFAULT_PARALLELISM);
	}

	public boolean getDetachedMode() {
		return !configuration.getBoolean(DeploymentOptions.ATTACHED);
	}

	public SavepointRestoreSettings getSavepointRestoreSettings() {
		return SavepointRestoreSettings.fromConfiguration(configuration);
	}

	public boolean isShutdownOnAttachedExit() {
		return configuration.getBoolean(DeploymentOptions.SHUTDOWN_IF_ATTACHED);
	}
}
