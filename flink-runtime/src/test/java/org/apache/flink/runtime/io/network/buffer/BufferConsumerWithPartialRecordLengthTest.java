package org.apache.flink.runtime.io.network.buffer;

import org.apache.flink.core.memory.MemorySegmentFactory;

import org.junit.After;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;

import static java.util.Objects.requireNonNull;
import static org.apache.flink.runtime.io.network.buffer.BufferBuilderAndConsumerTest.assertContent;
import static org.apache.flink.runtime.io.network.buffer.BufferBuilderAndConsumerTest.toByteBuffer;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Test for BufferConsumerWithPartialRecordLength.
 */
public class BufferConsumerWithPartialRecordLengthTest {
	private static final int BUFFER_INT_SIZE = 4;
	private static final int BUFFER_SIZE = BUFFER_INT_SIZE * Integer.BYTES;
	private final ArrayDeque<BufferConsumerWithPartialRecordLength> buffers =
		new ArrayDeque<>();

	private BufferBuilder builder = null;

	@After
	public void clear() {
		buffers.clear();
		builder = null;
	}

	@Test
	public void testFillRecordLessThanOneBuffer() {
		writeToBuffer(toByteBuffer(0, 1));

		assertEquals(buffers.size(), 1);

		BufferConsumerWithPartialRecordLength consumer = buffers.poll();
		assertNotNull(consumer);
		assertEquals(0, consumer.getPartialRecordLength());
		consumer.cleanupPartialRecord();
		assertContent(consumer.build(), 0, 1);
	}

	@Test
	public void testFillRecordWithOneBuffer() {
		writeToBuffer(toByteBuffer(0, 1, 2, 3));

		assertEquals(buffers.size(), 1);

		BufferConsumerWithPartialRecordLength consumer = buffers.poll();
		assertNotNull(consumer);
		assertEquals(0, consumer.getPartialRecordLength());
		consumer.cleanupPartialRecord();
		assertContent(consumer.build(), 0, 1, 2, 3);
	}

	@Test
	public void testFillRecordMoreThanOneBuffer() {
		writeToBuffer(toByteBuffer(0, 1, 2, 3, 42));

		assertEquals(buffers.size(), 2);

		// buffer starts with a full record
		BufferConsumerWithPartialRecordLength consumer1 = buffers.poll();
		assertEquals(0, requireNonNull(consumer1).getPartialRecordLength());
		assertTrue(consumer1.cleanupPartialRecord());
		assertContent(consumer1.build(), 0, 1, 2, 3);

		// buffer starts with partial record, partial record ends within the buffer
		// skip the partial record, return an empty buffer
		BufferConsumerWithPartialRecordLength consumer2 = buffers.poll();
		assertTrue(requireNonNull(consumer2).cleanupPartialRecord());
		assertEquals(consumer2.build().readableBytes(), 0);
	}

	@Test
	public void testFillRecordWithTwoBuffer() {
		writeToBuffer(toByteBuffer(0, 1, 2, 3, 4, 5, 6, 7));

		assertEquals(buffers.size(), 2);

		buffers.poll();
		BufferConsumerWithPartialRecordLength consumer = buffers.poll();
		assertEquals(16, requireNonNull(consumer).getPartialRecordLength());
		assertFalse(requireNonNull(consumer).cleanupPartialRecord());
		assertEquals(consumer.build().readableBytes(), 0);
	}

	@Test
	public void testFillTwoRecordWithPartialBuffer() {
		writeToBuffer(toByteBuffer(0, 1, 2, 3, 4));
		writeToBuffer(toByteBuffer(5, 6, 7));

		assertEquals(2, buffers.size());

		buffers.poll();
		BufferConsumerWithPartialRecordLength consumer = buffers.poll();
		assertEquals(4, requireNonNull(consumer).getPartialRecordLength());
		assertTrue(requireNonNull(consumer).cleanupPartialRecord());
		assertContent(consumer.build(), 5, 6, 7);
	}

	private void writeToBuffer(ByteBuffer record) {
		if (builder == null) {
			builder = createBufferBuilder();
			buffers.add(
				new BufferConsumerWithPartialRecordLength(
					builder.createBufferConsumerFromBeginning(), 0));
		}
		builder.appendAndCommit(record);

		while (record.hasRemaining()) {
			builder.finish();
			builder = createBufferBuilder();
			final int partialRecordBytes = builder.appendAndCommit(record);
			buffers.add(
				new BufferConsumerWithPartialRecordLength(
					builder.createBufferConsumerFromBeginning(), partialRecordBytes));
		}

		if (builder.isFull()) {
			builder.finish();
			builder = null;
		}
	}

	private BufferBuilder createBufferBuilder() {
		return new BufferBuilder(
			MemorySegmentFactory.allocateUnpooledSegment(BUFFER_SIZE),
			FreeingBufferRecycler.INSTANCE);
	}
}
