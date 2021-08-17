package org.apache.flink.runtime.io.network.buffer;

import org.apache.flink.core.memory.MemorySegment;

import org.apache.flink.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.flink.shaded.netty4.io.netty.buffer.ByteBufAllocator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;

/**
 * It indicates that channel is reset and all remaining partial data should be discarded.
 */
public class UnavailableBuffer implements Buffer {
	private static final Logger LOG = LoggerFactory.getLogger(UnavailableBuffer.class);

	private static final String EXCEPTION_INFO = "Do not use UnavailableBuffer as normal buffer " +
		"for that it is only a flag currently.";

	@Override
	public boolean isBuffer() {
		LOG.warn(EXCEPTION_INFO);
		return true;
	}

	@Override
	public void tagAsEvent() {
		LOG.warn(EXCEPTION_INFO);
	}

	@Override
	public MemorySegment getMemorySegment() {
		LOG.warn(EXCEPTION_INFO);
		return null;
	}

	@Override
	public int getMemorySegmentOffset() {
		LOG.warn(EXCEPTION_INFO);
		return 0;
	}

	@Override
	public BufferRecycler getRecycler() {
		LOG.warn(EXCEPTION_INFO);
		return null;
	}

	@Override
	public void recycleBuffer() {
		LOG.warn(EXCEPTION_INFO);
	}

	@Override
	public boolean isRecycled() {
		LOG.warn(EXCEPTION_INFO);
		return false;
	}

	@Override
	public Buffer retainBuffer() {
		LOG.warn(EXCEPTION_INFO);
		return null;
	}

	@Override
	public Buffer readOnlySlice() {
		LOG.warn(EXCEPTION_INFO);
		return null;
	}

	@Override
	public Buffer readOnlySlice(int index, int length) {
		LOG.warn(EXCEPTION_INFO);
		return null;
	}

	@Override
	public int getMaxCapacity() {
		LOG.warn(EXCEPTION_INFO);
		return 0;
	}

	@Override
	public int getReaderIndex() {
		LOG.warn(EXCEPTION_INFO);
		return 0;
	}

	@Override
	public void setReaderIndex(int readerIndex) throws IndexOutOfBoundsException {
		LOG.warn(EXCEPTION_INFO);
	}

	@Override
	public int getSize() {
		LOG.warn(EXCEPTION_INFO);
		return 0;
	}

	@Override
	public void setSize(int writerIndex) {
		LOG.warn(EXCEPTION_INFO);
	}

	@Override
	public int readableBytes() {
		LOG.warn(EXCEPTION_INFO);
		return 0;
	}

	@Override
	public ByteBuffer getNioBufferReadable() {
		LOG.warn(EXCEPTION_INFO);
		return null;
	}

	@Override
	public ByteBuffer getNioBuffer(int index, int length) throws IndexOutOfBoundsException {
		LOG.warn(EXCEPTION_INFO);
		return null;
	}

	@Override
	public void setAllocator(ByteBufAllocator allocator) {
		LOG.warn(EXCEPTION_INFO);
	}

	@Override
	public ByteBuf asByteBuf() {
		LOG.warn(EXCEPTION_INFO);
		return null;
	}

	@Override
	public boolean isCompressed() {
		LOG.warn(EXCEPTION_INFO);
		return false;
	}

	@Override
	public void setCompressed(boolean isCompressed) {
		LOG.warn(EXCEPTION_INFO);
	}
}
