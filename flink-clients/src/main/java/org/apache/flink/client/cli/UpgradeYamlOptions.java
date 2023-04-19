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

import org.apache.commons.cli.CommandLine;

import static org.apache.flink.client.cli.CliFrontendParser.UPGRADE_JOB_ID;
import static org.apache.flink.client.cli.CliFrontendParser.UPGRADE_KEY_VALUES;
import static org.apache.flink.client.cli.CliFrontendParser.UPGRADE_RANGE;
import static org.apache.flink.client.cli.CliFrontendParser.UPGRADE_TYPE;

/**
 * Command line options for the SAVEPOINT command.
 */
public class UpgradeYamlOptions extends CommandLineOptions {

	private final String[] args;
	private final String type;
	private final String jobId;
	private final String taskRange;
	private final String kv;

	public UpgradeYamlOptions(CommandLine line) {
		super(line);
		args = line.getArgs();
		type = line.getOptionValue(UPGRADE_TYPE.getOpt());
		jobId = line.getOptionValue(UPGRADE_JOB_ID.getOpt());
		taskRange = line.getOptionValue(UPGRADE_RANGE.getOpt());
		kv = line.getOptionValue(UPGRADE_KEY_VALUES.getOpt());
	}

	public String[] getArgs() {
		return args == null ? new String[0] : args;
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

	public String getKv() {
		return kv;
	}

}
