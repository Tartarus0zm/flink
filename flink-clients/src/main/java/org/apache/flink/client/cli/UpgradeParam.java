package org.apache.flink.client.cli;

import org.apache.commons.cli.CommandLine;

import static org.apache.flink.client.cli.CliFrontendParser.UPGRADE_JOB_ID;
import static org.apache.flink.client.cli.CliFrontendParser.UPGRADE_RANGE;
import static org.apache.flink.client.cli.CliFrontendParser.UPGRADE_TYPE;

/**
 * Command line options for the ADAPT command.
 */
public class UpgradeParam {
	private final String type;
	private final String jobId;
	private final String taskRange;

	UpgradeParam(CommandLine line) {
		this.type = line.getOptionValue(UPGRADE_TYPE.getOpt());
		this.jobId = line.getOptionValue(UPGRADE_JOB_ID.getOpt());
		this.taskRange = line.getOptionValue(UPGRADE_RANGE.getOpt());
	}

	public String getType() {
		return type;
	}

	public String getJobId() {
		return jobId;
	}

	public String getTaskRange() {
		return taskRange;
	}

	@Override
	public String toString() {
		return "AdaptParam{" +
			"adaptType='" + type + '\'' +
			", jobId='" + jobId + '\'' +
			", taskRange='" + taskRange + '\'' +
			'}';
	}
}
