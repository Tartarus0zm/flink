package org.apache.flink.client.cli;

import org.apache.flink.configuration.ConfigOption;

import java.util.Map;

import static org.apache.flink.configuration.ConfigOptions.key;

public class UpgradeOptions {
	public static final String VERTEX_UPDATE = "vertexUpdate";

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
}
