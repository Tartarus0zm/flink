package org.apache.flink.runtime.io.network.buffer;

import org.apache.flink.core.memory.MemorySegment;

import org.apache.flink.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.flink.shaded.netty4.io.netty.buffer.ByteBufAllocator;

import java.nio.ByteBuffer;

/**
 * It indicates that channel is reset and all remaining partial data should be discarded.
 */
public class UnavailableBuffer implements Buffer {
	@Override
	public boolean isBuffer() {
		return true;
	}

	@Override
	public void tagAsEvent() {

	}

	@Override
	public MemorySegment getMemorySegment() {
		return null;
	}

	@Override
	public int getMemorySegmentOffset() {
		return 0;
	}

	@Override
	public BufferRecycler getRecycler() {
		return null;
	}

	@Override
	public void recycleBuffer() {

	}

	@Override
	public boolean isRecycled() {
		return false;
	}

	@Override
	public Buffer retainBuffer() {
		return null;
	}

	@Override
	public Buffer readOnlySlice() {
		return null;
	}

	@Override
	public Buffer readOnlySlice(int index, int length) {
		return null;
	}

	@Override
	public int getMaxCapacity() {
		return 0;
	}

	@Override
	public int getReaderIndex() {
		return 0;
	}

	@Override
	public void setReaderIndex(int readerIndex) throws IndexOutOfBoundsException {

	}

	@Override
	public int getSize() {
		return 0;
	}

	@Override
	public void setSize(int writerIndex) {

	}

	@Override
	public int readableBytes() {
		return 0;
	}

	@Override
	public ByteBuffer getNioBufferReadable() {
		return null;
	}

	@Override
	public ByteBuffer getNioBuffer(int index, int length) throws IndexOutOfBoundsException {
		return null;
	}

	@Override
	public void setAllocator(ByteBufAllocator allocator) {

	}

	@Override
	public ByteBuf asByteBuf() {
		return null;
	}

	@Override
	public boolean isCompressed() {
		return false;
	}

	@Override
	public void setCompressed(boolean isCompressed) {

	}
}
