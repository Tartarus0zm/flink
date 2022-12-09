package org.apache.flink.runtime.executiongraph.metrics;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Start phase in restart. it is the time between {@link JobStatus#RUNNING} and all tasks RUNNING.
 */
public class RestartTimeGauge1 implements Gauge<Long> {
	public static final String METRIC_NAME = "restartingTime1";

	// ------------------------------------------------------------------------

	private final ExecutionGraph eg;

	public RestartTimeGauge1(ExecutionGraph executionGraph) {
		this.eg = checkNotNull(executionGraph);
	}

	// ------------------------------------------------------------------------

	@Override
	public Long getValue() {
		final JobStatus status = eg.getState();

		final long switchToRunningTimestamp = eg.getStatusTimestamp(JobStatus.RUNNING);

		final long totalRunningTimestamp;
		final long lastStartTime;

		if (switchToRunningTimestamp <= 0) {
			// we haven't yet started our job
			return 0L;
		}
		else if ((totalRunningTimestamp = eg.getTotalRunningTimestamp()) >= switchToRunningTimestamp) {
			// we have transitioned to total RUNNING since JobStatus.RUNNING
			lastStartTime = totalRunningTimestamp - switchToRunningTimestamp;
		}
		else if (status.isTerminalState()) {
			// since the last JobStatus.RUNNING we've switched to a terminal state without touching
			// the total RUNNING (e.g. failing from DEPLOYING)
			lastStartTime = eg.getStatusTimestamp(status) - switchToRunningTimestamp;
		}
		else {
			// we're still somewhere between RUNNING and total RUNNING
			lastStartTime  = System.currentTimeMillis() - switchToRunningTimestamp;
		}

		// we guard this with 'Math.max' to avoid negative timestamps when clocks re-sync
		return Math.max(lastStartTime, 0);
	}
}
