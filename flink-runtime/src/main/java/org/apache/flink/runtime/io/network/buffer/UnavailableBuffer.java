package org.apache.flink.runtime.io.network.buffer;

import org.apache.flink.core.memory.MemorySegment;

import org.apache.flink.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.flink.shaded.netty4.io.netty.buffer.ByteBufAllocator;

import java.nio.ByteBuffer;

/**
 * It indicates that channel is reset and all remaining partial data should be discarded.
 */
public class UnavailableBuffer implements Buffer {
	private static final String EXCEPTION_INFO = "UnavailableBuffer is only a flag currently.";

	@Override
	public boolean isBuffer() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public void tagAsEvent() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public MemorySegment getMemorySegment() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public int getMemorySegmentOffset() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public BufferRecycler getRecycler() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public void recycleBuffer() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public boolean isRecycled() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public Buffer retainBuffer() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public Buffer readOnlySlice() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public Buffer readOnlySlice(int index, int length) {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public int getMaxCapacity() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public int getReaderIndex() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public void setReaderIndex(int readerIndex) throws IndexOutOfBoundsException {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public int getSize() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public void setSize(int writerIndex) {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public int readableBytes() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public ByteBuffer getNioBufferReadable() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public ByteBuffer getNioBuffer(int index, int length) throws IndexOutOfBoundsException {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public void setAllocator(ByteBufAllocator allocator) {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public ByteBuf asByteBuf() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public boolean isCompressed() {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}

	@Override
	public void setCompressed(boolean isCompressed) {
		throw new UnsupportedOperationException(EXCEPTION_INFO);
	}
}
