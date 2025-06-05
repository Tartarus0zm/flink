/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.io.network.buffer;

import org.apache.flink.core.memory.MemorySegment;

import org.apache.flink.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.flink.shaded.netty4.io.netty.buffer.ByteBufAllocator;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;

import static org.apache.flink.util.Preconditions.checkState;

/** Direct heap buffer which wrap the record. */
public class DirectHeapBuffer implements Buffer {
    private final Object record;

    private boolean isReleased = false;
    private final int size;

    public DirectHeapBuffer(Object record, int size) {
        checkState(record.getClass().getSuperclass().getSimpleName().equals("StreamElement"));
        checkState(size >= 0);
        if (record.getClass().getSimpleName().equals("StreamRecord")) {
            try {
                Method method = record.getClass().getMethod("copy");
                this.record = method.invoke(record);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        } else {
            this.record = record;
        }
        this.size = size;
    }

    public Object getRecord() {
        return record;
    }

    @Override
    public boolean isBuffer() {
        return true;
    }

    @Override
    public MemorySegment getMemorySegment() {
        throw new UnsupportedOperationException("DirectHeapBuffer should not have memory segment.");
    }

    @Override
    public int getMemorySegmentOffset() {
        return -1;
    }

    @Override
    public BufferRecycler getRecycler() {
        throw new UnsupportedOperationException("DirectHeapBuffer cannot be recycled.");
    }

    @Override
    public void recycleBuffer() {
        isReleased = true;
    }

    @Override
    public boolean isRecycled() {
        return isReleased;
    }

    @Override
    public Buffer retainBuffer() {
        return this;
    }

    @Override
    public Buffer readOnlySlice() {
        throw new UnsupportedOperationException("DirectHeapBuffer cannot be sliced.");
    }

    @Override
    public Buffer readOnlySlice(int index, int length) {
        throw new UnsupportedOperationException("DirectHeapBuffer cannot be sliced.");
    }

    @Override
    public int getMaxCapacity() {
        return Integer.MAX_VALUE;
    }

    @Override
    public int getReaderIndex() {
        return 0;
    }

    @Override
    public void setReaderIndex(int readerIndex) throws IndexOutOfBoundsException {
        throw new UnsupportedOperationException("DirectHeapBuffer cannot be sliced.");
    }

    @Override
    public int getSize() {
        return size;
    }

    @Override
    public void setSize(int writerIndex) {
        throw new UnsupportedOperationException("DirectHeapBuffer cannot be sliced.");
    }

    @Override
    public int readableBytes() {
        return size;
    }

    @Override
    public ByteBuffer getNioBufferReadable() {
        throw new UnsupportedOperationException();
    }

    @Override
    public ByteBuffer getNioBuffer(int index, int length) throws IndexOutOfBoundsException {
        throw new UnsupportedOperationException();
    }

    @Override
    public void setAllocator(ByteBufAllocator allocator) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ByteBuf asByteBuf() {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean isCompressed() {
        return false;
    }

    @Override
    public void setCompressed(boolean isCompressed) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void setRecycler(BufferRecycler bufferRecycler) {
        throw new UnsupportedOperationException("DirectHeapBuffer cannot set recycler.");
    }

    @Override
    public DataType getDataType() {
        return DataType.DATA_BUFFER;
    }

    @Override
    public void setDataType(DataType dataType) {
        throw new UnsupportedOperationException();
    }

    @Override
    public int refCnt() {
        return -1;
    }

    @Override
    public String toString() {
        return "DirectHeapBuffer{" + "record=" + record + '}';
    }
}
