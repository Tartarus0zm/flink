package org.apache.flink.streaming.connectors.kafka.internals;

import java.util.Arrays;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * Calculate speed for watermark or kafkaTimestamp.
 */
public class SpeedCounter {
	private static final int VALID_INTERVAL_SIZE = 3;

	private long processingTimeStart = Long.MAX_VALUE;
	private long progressStart = Long.MAX_VALUE;

	private volatile boolean stopped = true;

	private long speedSec = Long.MIN_VALUE;

	private int index = -1;
	private long [] processIntervals = new long[VALID_INTERVAL_SIZE];
	private long [] progressIntervals = new long[VALID_INTERVAL_SIZE];

	public SpeedCounter() {
	}

	public boolean isStopped() {
		return stopped;
	}

	public void start(long processingTimeStart, long progressStart) {
		checkArgument(stopped);
		stopped = false;

		this.processingTimeStart = processingTimeStart;
		this.progressStart = progressStart;
	}

	public long stop(long processingTimeStop, long progressStop) {
		checkArgument(!stopped);
		stopped = true;

		if (processingTimeStop - processingTimeStart >= 1000) {
			index = (index + 1) % VALID_INTERVAL_SIZE;
			processIntervals[index] = processingTimeStop - processingTimeStart;
			progressIntervals[index] = progressStop - progressStart;

			computeSpeed();
		}
		return speedSec;
	}

	private void computeSpeed() {
		long processIntervalSum = 0;
		long progressIntervalSum = 0;
		for (int i = 0; i < VALID_INTERVAL_SIZE; ++i) {
			if (processIntervals[i] >= 1000) {
				processIntervalSum += processIntervals[i];
				progressIntervalSum += progressIntervals[i];
			}
		}
		speedSec = progressIntervalSum / (processIntervalSum / 1000);
	}

	public long getSpeedSec() {
		checkArgument(stopped);
		return speedSec;
	}

	@Override
	public String toString() {
		return "SpeedCounter{" +
			"processingTimeStart=" + processingTimeStart +
			", progressStart=" + progressStart +
			", stopped=" + stopped +
			", speedSec=" + speedSec +
			", index=" + index +
			", processIntervals=" + Arrays.toString(processIntervals) +
			", progressIntervals=" + Arrays.toString(progressIntervals) +
			'}';
	}
}
