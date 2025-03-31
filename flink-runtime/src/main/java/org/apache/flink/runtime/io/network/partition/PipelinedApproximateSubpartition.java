package org.apache.flink.runtime.io.network.partition;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.runtime.io.network.buffer.Buffer;
import org.apache.flink.runtime.io.network.buffer.BufferConsumerWithPartialRecordLength;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.concurrent.GuardedBy;

import java.io.IOException;

import static org.apache.flink.util.Preconditions.checkState;

/**
 * PipelinedSubpartition for single task failOver.
 */
public class PipelinedApproximateSubpartition extends PipelinedSubpartition {
	protected static final Logger LOG = LoggerFactory.getLogger(PipelinedApproximateSubpartition.class);

	@GuardedBy("lock")
	private boolean cleanupPartialRecord = false;

	public PipelinedApproximateSubpartition(int index, ResultPartition parent, int maxBufferSizeInLocalTransport) {
		super(index, parent, maxBufferSizeInLocalTransport);
	}

	@Override
	public PipelinedSubpartitionView createReadView(BufferAvailabilityListener availabilityListener) throws IOException {
		final boolean notifyDataAvailable;

		lock.lock();
		try {
			checkState(!isReleased);

			releaseView();
			readView = new PipelinedApproximateSubpartitionView(this, availabilityListener);
			notifyDataAvailable = !buffers.isEmpty();
		} finally {
			lock.unlock();
		}

		if (notifyDataAvailable) {
			notifyDataAvailable();
		}

		return readView;
	}

	@Override
	public Buffer buildSliceBuffer(BufferConsumerWithPartialRecordLength bufferConsumerWithPartialRecordLength) {
		if (cleanupPartialRecord) {
			cleanupPartialRecord = !bufferConsumerWithPartialRecordLength.cleanupPartialRecord();
		}
		return bufferConsumerWithPartialRecordLength.getBufferConsumer().build();
	}

	private void releaseView() {
		if (readView != null) {
			LOG.info("Release old readView {}", readView);
			readView.releaseAllResources();
			readView = null;
			cleanupPartialRecord = true;
		}
	}

	@VisibleForTesting
	void setCleanupPartialRecord(boolean cleanupPartialRecord) {
		this.cleanupPartialRecord = cleanupPartialRecord;
	}

	@VisibleForTesting
	boolean isCleanupPartialRecord() {
		return cleanupPartialRecord;
	}
}
