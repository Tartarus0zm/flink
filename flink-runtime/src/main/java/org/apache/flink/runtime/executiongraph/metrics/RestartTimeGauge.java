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

package org.apache.flink.runtime.executiongraph.metrics;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Gauge which returns the last restarting time.
 * 
 * <p>Restarting time is the time between {@link JobStatus#RESTARTING} and all tasks Running,
 * or a terminal state if totalRunning was not reached.
 * 
 * <p>If the job has not yet reached either of these states, then the time is measured since reaching
 * {@link JobStatus#RESTARTING}. If it is still the initial job execution, then the gauge will return 0.
 */
public class RestartTimeGauge implements Gauge<Long> {

	public static final String METRIC_NAME = "restartingTime";

	// ------------------------------------------------------------------------

	private final ExecutionGraph eg;

	public RestartTimeGauge(ExecutionGraph executionGraph) {
		this.eg = checkNotNull(executionGraph);
	}

	// ------------------------------------------------------------------------

	@Override
	public Long getValue() {
		final JobStatus status = eg.getState();

		final long restartingTimestamp = eg.getStatusTimestamp(JobStatus.RESTARTING);

		final long totalRunningTimestamp;
		final long lastRestartTime;

		if (restartingTimestamp <= 0) {
			// we haven't yet restarted our job
			return 0L;
		}
		else if ((totalRunningTimestamp = eg.getTotalRunningTimestamp()) >= restartingTimestamp) {
			// we have transitioned to total RUNNING since the last restart
			lastRestartTime = totalRunningTimestamp - restartingTimestamp;
		}
		else if (status.isTerminalState()) {
			// since the last restart we've switched to a terminal state without touching
			// total RUNNING (e.g. failing from RESTARTING)
			lastRestartTime = eg.getStatusTimestamp(status) - restartingTimestamp;
		}
		else {
			// we're still somewhere between RESTARTING and total RUNNING
			lastRestartTime  = System.currentTimeMillis() - restartingTimestamp;
		}

		// we guard this with 'Math.max' to avoid negative timestamps when clocks re-sync 
		return Math.max(lastRestartTime, 0);
	}
}
