package org.apache.flink.client.cli;

import org.apache.commons.cli.CommandLine;

import static org.apache.flink.client.cli.CliFrontendParser.UPGRADE_JOB_ID;
import static org.apache.flink.client.cli.CliFrontendParser.UPGRADE_RANGE;
import static org.apache.flink.client.cli.CliFrontendParser.UPGRADE_TYPE;

public class UpgradedProgramOptions extends ProgramOptions {
	private final String type;
	private final String jobId;
	private final String taskRange;

	public UpgradedProgramOptions(CommandLine line) throws CliArgsException {
		super(line);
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
}
