package org.apache.flink.streaming.connectors.kafka.internals;

import java.util.Arrays;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * Calculate speed for watermark or kafkaTimestamp.
 */
public class SpeedCounter {
	private static final int VALID_INTERVAL_SIZE = 3;

	private volatile long processingTimeStart = Long.MAX_VALUE;
	private volatile long progressStart = Long.MAX_VALUE;

	private boolean stopped = false;

	private volatile long speedSec = Long.MIN_VALUE;

	private int index = -1;
	private final long [] processIntervals = new long[VALID_INTERVAL_SIZE];
	private final long [] progressIntervals = new long[VALID_INTERVAL_SIZE];

	public SpeedCounter() {
	}

	public boolean isStopped() {
		return stopped;
	}

	public void start(long processingTimeStart, long progressStart) {
		checkArgument(stopped, "When start SpeedCounter, stopped should be true.");
		stopped = false;

		this.processingTimeStart = processingTimeStart;
		this.progressStart = progressStart;
	}

	public long stop(long processingTimeStop, long progressStop) {
		checkArgument(!stopped, "When stop SpeedCounter, stopped should be false.");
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
		return speedSec;
	}

	public void setSpeedSec(long speedSec) {
		this.speedSec = speedSec;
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
