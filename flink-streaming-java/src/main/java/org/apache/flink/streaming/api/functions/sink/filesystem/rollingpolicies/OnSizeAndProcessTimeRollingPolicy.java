package org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.streaming.api.functions.sink.filesystem.PartFileInfo;
import org.apache.flink.util.Preconditions;

import java.io.IOException;

/**
 * for Batch.
 */
public final class OnSizeAndProcessTimeRollingPolicy<IN, BucketID> extends CheckpointRollingPolicy<IN, BucketID> {
	private static final long serialVersionUID = 1L;
	private static final long DEFAULT_INACTIVITY_INTERVAL = 60_000L;
	private static final long DEFAULT_ROLLOVER_INTERVAL = 60_000L;
	private static final long DEFAULT_MAX_PART_SIZE = 128 * 1024 * 1024L;
	private final long partSize;
	private final long rolloverInterval;
	private final long inactivityInterval;

	/**
	 * Private constructor to avoid direct instantiation.
	 */
	private OnSizeAndProcessTimeRollingPolicy(long partSize, long rolloverInterval, long inactivityInterval) {
		Preconditions.checkArgument(partSize > 0L);
		Preconditions.checkArgument(rolloverInterval > 0L);
		Preconditions.checkArgument(inactivityInterval > 0L);

		this.partSize = partSize;
		this.rolloverInterval = rolloverInterval;
		this.inactivityInterval = inactivityInterval;
	}

	@Override
	public boolean shouldRollOnCheckpoint(PartFileInfo<BucketID> partFileState) {
		return false;
	}

	@Override
	public boolean shouldRollOnEvent(PartFileInfo<BucketID> partFileState, IN element) throws IOException {
		return partFileState.getSize() > partSize;
	}

	@Override
	public boolean shouldRollOnProcessingTime(final PartFileInfo<BucketID> partFileState, final long currentTime) {
		return currentTime - partFileState.getCreationTime() >= rolloverInterval ||
			currentTime - partFileState.getLastUpdateTime() >= inactivityInterval;
	}

	/**
	 * Returns the maximum part file size before rolling.
	 * @return Max size in bytes
	 */
	public long getMaxPartSize() {
		return partSize;
	}

	/**
	 * Returns the maximum time duration a part file can stay open before rolling.
	 * @return Time duration in milliseconds
	 */
	public long getRolloverInterval() {
		return rolloverInterval;
	}

	/**
	 * Returns time duration of allowed inactivity after which a part file will have to roll.
	 * @return Time duration in milliseconds
	 */
	public long getInactivityInterval() {
		return inactivityInterval;
	}

	/**
	 * Creates a new {@link OnSizeAndProcessTimeRollingPolicy.PolicyBuilder} that is used to configure and build
	 * an instance of {@code DefaultRollingPolicy}.
	 */
	public static OnSizeAndProcessTimeRollingPolicy.PolicyBuilder builder() {
		return new OnSizeAndProcessTimeRollingPolicy.PolicyBuilder(
			DEFAULT_MAX_PART_SIZE,
			DEFAULT_ROLLOVER_INTERVAL,
			DEFAULT_INACTIVITY_INTERVAL);
	}

	/**
	 * A helper class that holds the configuration properties for the {@link DefaultRollingPolicy}.
	 * The {@link PolicyBuilder#build()} method must be called to instantiate the policy.
	 */
	@PublicEvolving
	public static final class PolicyBuilder {

		private final long partSize;

		private final long rolloverInterval;

		private final long inactivityInterval;

		private PolicyBuilder(
			final long partSize,
			final long rolloverInterval,
			final long inactivityInterval) {
			this.partSize = partSize;
			this.rolloverInterval = rolloverInterval;
			this.inactivityInterval = inactivityInterval;
		}

		/**
		 * Sets the part size above which a part file will have to roll.
		 * @param size the allowed part size.
		 */
		public PolicyBuilder withMaxPartSize(final long size) {
			Preconditions.checkState(size > 0L);
			return new PolicyBuilder(size, rolloverInterval, inactivityInterval);
		}

		/**
		 * Sets the interval of allowed inactivity after which a part file will have to roll.
		 * The frequency at which this is checked is controlled by the
		 * {@link org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink.RowFormatBuilder#withBucketCheckInterval(long)}
		 * setting.
		 * @param interval the allowed inactivity interval.
		 */
		public PolicyBuilder withInactivityInterval(final long interval) {
			Preconditions.checkState(interval > 0L);
			return new PolicyBuilder(partSize, rolloverInterval, interval);
		}

		/**
		 * Sets the max time a part file can stay open before having to roll.
		 * The frequency at which this is checked is controlled by the
		 * {@link org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink.RowFormatBuilder#withBucketCheckInterval(long)}
		 * setting.
		 * @param interval the desired rollover interval.
		 */
		public PolicyBuilder withRolloverInterval(final long interval) {
			Preconditions.checkState(interval > 0L);
			return new PolicyBuilder(partSize, interval, inactivityInterval);
		}

		/**
		 * Creates the actual policy.
		 */
		public <IN, BucketID> OnSizeAndProcessTimeRollingPolicy<IN, BucketID> build() {
			return new OnSizeAndProcessTimeRollingPolicy<>(partSize, rolloverInterval, inactivityInterval);
		}
	}

}
