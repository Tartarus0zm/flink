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

package org.apache.flink.configuration;

import java.util.Map;

import static org.apache.flink.configuration.ConfigOptions.key;

public class UpgradeOptions {
	public static final String VERTEX_UPDATE = "vertexUpdate";
	public static final String YAML_UPDATE = "yaml";

	public static final ConfigOption<String> RUNTIME_UPGRADE_TYPE =
		key("runtime.upgrade.type")
			.noDefaultValue()
			.withDescription("");

	public static final ConfigOption<String> RUNTIME_UPGRADE_JOB_ID =
		key("runtime.upgrade.jobId")
			.noDefaultValue()
			.withDescription("");

	public static final ConfigOption<Map<String, String>> RUNTIME_UPGRADE_Job_VERTEX_SUBTASK_RANGE =
		key("runtime.upgrade.jobVertexSubtaskRange")
			.mapType()
			.noDefaultValue()
			.withDescription("The key is the job vertex and the value is subtask range such as vertex0:[0-10].");

	// TODO: Support the param when upgrading by restful in runtime.
	public static final ConfigOption<Boolean> RUNTIME_UPGRADE_REUSE_TASKMANAGER =
		key("runtime.upgrade.reuse-taskmanager")
			.defaultValue(true)
			.withDescription("Whether to reuse the existing taskmanagers when upgrading. " +
				"If not, flink will ensure that the upgraded task is deployed into a new allocated taskmanager." +
				"Users can disable the param if the old taskmanager will interrupt the new task.");
}
