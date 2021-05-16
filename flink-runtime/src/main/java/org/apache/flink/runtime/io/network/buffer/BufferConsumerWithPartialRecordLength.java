package org.apache.flink.runtime.io.network.buffer;

import javax.annotation.concurrent.NotThreadSafe;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * A wrapper for BufferConsumer to deal with partial record.
 */
@NotThreadSafe
public class BufferConsumerWithPartialRecordLength {
	private final BufferConsumer bufferConsumer;
	private final int partialRecordLength;

	public BufferConsumerWithPartialRecordLength(BufferConsumer bufferConsumer, int partialRecordLength) {
		checkArgument(partialRecordLength >= 0 && partialRecordLength <= bufferConsumer.getBufferMaxCapacity(),
			"partialRecordLength should be in [0, bufferMaxCapacity].");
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
