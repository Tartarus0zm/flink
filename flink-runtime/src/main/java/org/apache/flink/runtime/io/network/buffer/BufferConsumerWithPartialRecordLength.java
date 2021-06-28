package org.apache.flink.runtime.io.network.buffer;

import javax.annotation.concurrent.NotThreadSafe;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * A wrapper for BufferConsumer to deal with partial record.
 */
@NotThreadSafe
public class BufferConsumerWithPartialRecordLength {
	private final BufferConsumer bufferConsumer;
	/** The length of the first record in the buffer. */
	private final int partialRecordLength;

	public BufferConsumerWithPartialRecordLength(BufferConsumer bufferConsumer, int partialRecordLength) {
		checkArgument(partialRecordLength >= -1 && partialRecordLength <= bufferConsumer.getBufferMaxCapacity(),
			"partialRecordLength should be less than bufferMaxCapacity. -1 means no need for cleanup.");
		this.bufferConsumer = bufferConsumer;
		this.partialRecordLength = partialRecordLength;
	}

	public Buffer build() {
		return bufferConsumer.build();
	}

	public BufferConsumer getBufferConsumer() {
		return bufferConsumer;
	}

	public int getPartialRecordLength() {
		return partialRecordLength;
	}

	public boolean cleanupPartialRecord() {
		checkArgument(partialRecordLength >= 0,
			"partialRecordLength must be equal or bigger than zero when cleanup.");
		// TODO: more cases to consider.
		if (partialRecordLength == 0 || !bufferConsumer.isStartOfDataBuffer()) {
			return true;
		}
		bufferConsumer.skip(partialRecordLength);
		if (partialRecordLength < bufferConsumer.getBufferMaxCapacity()) {
			return true;
		} else {
			return false;
		}
	}
}
