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

package org.apache.flink.runtime.io.network.partition;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.runtime.io.network.api.EndOfPartitionEvent;
import org.apache.flink.runtime.io.network.api.serialization.EventSerializer;
import org.apache.flink.runtime.io.network.buffer.Buffer;
import org.apache.flink.runtime.io.network.buffer.BufferConsumer;
import org.apache.flink.runtime.io.network.buffer.BufferConsumerWithPartialRecordLength;

import org.apache.flink.runtime.io.network.buffer.DirectHeapBuffer;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * A pipelined in-memory only subpartition, which can be consumed once.
 *
 * <p>Whenever {@link #add(BufferConsumer, Integer)} adds a finished {@link BufferConsumer} or a second
 * {@link BufferConsumer} (in which case we will assume the first one finished), we will
 * {@link PipelinedSubpartitionView#notifyDataAvailable() notify} a read view created via
 * {@link #createReadView(BufferAvailabilityListener)} of new data availability. Except by calling
 * {@link #flush()} explicitly, we always only notify when the first finished buffer turns up and
 * then, the reader has to drain the buffers via {@link #pollBuffer()} until its return value shows
 * no more buffers being available. This results in a buffer queue which is either empty or has an
 * unfinished {@link BufferConsumer} left from which the notifications will eventually start again.
 *
 * <p>Explicit calls to {@link #flush()} will force this
 * {@link PipelinedSubpartitionView#notifyDataAvailable() notification} for any
 * {@link BufferConsumer} present in the queue.
 */
class PipelinedSubpartition extends ResultSubpartition {

	private static final Logger LOG = LoggerFactory.getLogger(PipelinedSubpartition.class);

	// ------------------------------------------------------------------------

	/** All buffers of this subpartition. Access to the buffers is synchronized on this object. */
	@GuardedBy("lock")
	protected final ArrayDeque<BufferConsumerWithPartialRecordLength> buffers = new ArrayDeque<>();
	protected final ReentrantLock lock = new ReentrantLock();

	/** The number of non-event buffers currently in this subpartition. */
	@GuardedBy("lock")
	private int buffersInBacklog;

	private AtomicInteger currentSize = new AtomicInteger(0);
	private final Condition notFull = lock.newCondition();

	/** The read view to consume this subpartition. */
	protected PipelinedSubpartitionView readView;

	/** Flag indicating whether the subpartition has been finished. */
	private boolean isFinished;

	private boolean isLocalTransport = false;

	@GuardedBy("lock")
	private boolean flushRequested;

	/** Flag indicating whether the subpartition has been released. */
	protected volatile boolean isReleased;

	/** The total number of buffers (both data and event buffers). */
	private long totalNumberOfBuffers;

	/** The total number of bytes (both data and event buffers). */
	private long totalNumberOfBytes;

	private final int maxBufferSizeInLocalTransport;

	// ------------------------------------------------------------------------

	PipelinedSubpartition(int index, ResultPartition parent, int maxBufferSizeInLocalTransport) {
		super(index, parent);
		this.maxBufferSizeInLocalTransport = maxBufferSizeInLocalTransport;
	}

	@Override
	public boolean add(BufferConsumer bufferConsumer, int partialRecordLength) {
		return add(bufferConsumer, partialRecordLength, false);
	}

	@Override
	public void finish() throws IOException {
		add(EventSerializer.toBufferConsumer(EndOfPartitionEvent.INSTANCE), 0, true);
		LOG.debug("{}: Finished {}.", parent.getOwningTaskName(), this);
	}

	private boolean add(BufferConsumer bufferConsumer, int partialRecordLength, boolean finish) {
		checkNotNull(bufferConsumer);

		final boolean notifyDataAvailable;

		lock.lock();
		try {
			if (isFinished || isReleased) {
				bufferConsumer.close();
				return false;
			}

			if (bufferConsumer.getBuffer() instanceof DirectHeapBuffer && bufferConsumer.getBuffer().getSize() > 0) {
				while (currentSize.get() > maxBufferSizeInLocalTransport) {
					LOG.debug("Current buffer size {} wait for downstream to consume.", currentSize.get());
					notifyDataAvailable();
					notFull.await(1, TimeUnit.SECONDS);
				}
				currentSize.addAndGet(bufferConsumer.getBuffer().getSize());
			}

			// Add the bufferConsumer and update the stats
			buffers.add(new BufferConsumerWithPartialRecordLength(bufferConsumer, partialRecordLength));
			updateStatistics(bufferConsumer);
			increaseBuffersInBacklog(bufferConsumer);
			notifyDataAvailable = shouldNotifyDataAvailable() || finish;

			isFinished |= finish;
		} catch (InterruptedException e) {
			throw new FlinkRuntimeException(e);
		} finally {
			lock.unlock();
		}

		if (notifyDataAvailable) {
			notifyDataAvailable();
		}

		return true;
	}

	@Override
	public void release() {
		// view reference accessible outside the lock, but assigned inside the locked scope
		final PipelinedSubpartitionView view;

		lock.lock();
		try {
			if (isReleased) {
				return;
			}

			// Release all available buffers
			for (BufferConsumerWithPartialRecordLength buffer : buffers) {
				buffer.getBufferConsumer().close();
			}
			buffers.clear();

			view = readView;
			readView = null;

			// Make sure that no further buffers are added to the subpartition
			isReleased = true;
		} finally {
			lock.unlock();
		}

		LOG.debug("{}: Released {}.", parent.getOwningTaskName(), this);

		if (view != null) {
			view.releaseAllResources();
		}
	}

	@Nullable
	BufferAndBacklog pollBuffer() {
		lock.lock();
		try {
			Buffer buffer = null;

			if (buffers.isEmpty()) {
				flushRequested = false;
			}

			while (!buffers.isEmpty()) {
				BufferConsumerWithPartialRecordLength bufferConsumer = buffers.peek();

				boolean shouldFinished = false;

				if (bufferConsumer.getBufferConsumer().getBuffer() instanceof DirectHeapBuffer) {
					buffer = bufferConsumer.getBufferConsumer().getBuffer();
				} else {
					buffer = buildSliceBuffer(bufferConsumer);
					if (!bufferConsumer.getBufferConsumer().isFinished() && buffers.size() != 1) {
						LOG.debug("When there are multiple buffers, an unfinished bufferConsumer can not be at the head of the buffers queue, unless the next buffer is direct heap buffer.");
						shouldFinished = true;
					}
				}

				if (buffers.size() == 1) {
					// turn off flushRequested flag if we drained all of the available data
					flushRequested = false;
				}

				if (bufferConsumer.getBufferConsumer().isFinished() || buffer instanceof DirectHeapBuffer) {
					buffers.pop().getBufferConsumer().close();
					decreaseBuffersInBacklogUnsafe(bufferConsumer.getBufferConsumer().isBuffer());
				}

				if (buffer instanceof DirectHeapBuffer) {
					int remain = currentSize.addAndGet(-buffer.getSize());
					checkState(remain >= 0);
					if (remain <= maxBufferSizeInLocalTransport) {
						LOG.debug("Current buffer size {} signal the upstream to continue", remain);
						notFull.signalAll();
					}
				}

				if (shouldFinished) {
					buffers.pop().getBufferConsumer().close();
					decreaseBuffersInBacklogUnsafe(bufferConsumer.getBufferConsumer().isBuffer());
					checkState(buffers.peek().getBufferConsumer().getBuffer() instanceof DirectHeapBuffer, "The next buffer of an unfinished buffer should be direct.");
					break;
				}

				if (buffer.readableBytes() > 0 || buffer instanceof DirectHeapBuffer) {
					break;
				}
				buffer.recycleBuffer();
				buffer = null;
				if (!bufferConsumer.getBufferConsumer().isFinished()) {
					break;
				}
			}

			if (buffer == null) {
				return null;
			}

			updateStatistics(buffer);
			// Do not report last remaining buffer on buffers as available to read (assuming it's unfinished).
			// It will be reported for reading either on flush or when the number of buffers in the queue
			// will be 2 or more.
			return new BufferAndBacklog(
				buffer,
				isAvailableUnsafe(),
				getBuffersInBacklog(),
				nextBufferIsEventUnsafe());
		} finally {
			lock.unlock();
		}
	}

	@Override
	public void notifyLocalTransport() {
		isLocalTransport = true;
	}

	@Override
	public boolean isLocalTransport() {
		return isLocalTransport;
	}

	public Buffer buildSliceBuffer(BufferConsumerWithPartialRecordLength bufferConsumerWithPartialRecordLength) {
		return bufferConsumerWithPartialRecordLength.getBufferConsumer().build();
	}

	boolean nextBufferIsEvent() {
		lock.lock();
		try {
			return nextBufferIsEventUnsafe();
		} finally {
			lock.unlock();
		}
	}

	private boolean nextBufferIsEventUnsafe() {
		assert lock.isHeldByCurrentThread();

		return !buffers.isEmpty() && !buffers.peekFirst().getBufferConsumer().isBuffer();
	}

	@Override
	public int releaseMemory() {
		// The pipelined subpartition does not react to memory release requests.
		// The buffers will be recycled by the consuming task.
		return 0;
	}

	@Override
	public boolean isReleased() {
		return isReleased;
	}

	@Override
	public PipelinedSubpartitionView createReadView(BufferAvailabilityListener availabilityListener) throws IOException {
		final boolean notifyDataAvailable;
		lock.lock();
		try {
			checkState(!isReleased);
			checkState(readView == null,
					"Subpartition %s of is being (or already has been) consumed, " +
					"but pipelined subpartitions can only be consumed once.", index, parent.getPartitionId());

			LOG.debug("{}: Creating read view for subpartition {} of partition {}.",
				parent.getOwningTaskName(), index, parent.getPartitionId());

			readView = new PipelinedSubpartitionView(this, availabilityListener);
			notifyDataAvailable = !buffers.isEmpty();
		} finally {
			lock.unlock();
		}
		if (notifyDataAvailable) {
			notifyDataAvailable();
		}

		return readView;
	}

	public boolean isAvailable() {
		lock.lock();
		try {
			return isAvailableUnsafe();
		} finally {
			lock.unlock();
		}
	}

	private boolean isAvailableUnsafe() {
		return flushRequested || getNumberOfFinishedBuffers() > 0;
	}

	// ------------------------------------------------------------------------

	int getCurrentNumberOfBuffers() {
		return buffers.size();
	}

	// ------------------------------------------------------------------------

	@Override
	public String toString() {
		final long numBuffers;
		final long numBytes;
		final boolean finished;
		final boolean hasReadView;

		lock.lock();
		try {
			numBuffers = getTotalNumberOfBuffers();
			numBytes = getTotalNumberOfBytes();
			finished = isFinished;
			hasReadView = readView != null;
		} finally {
			lock.unlock();
		}

		return String.format(
			"%s#%d [number of buffers: %d (%d bytes), number of buffers in backlog: %d, finished? %s, read view? %s]",
			getClass().getSimpleName(), index, numBuffers, numBytes, getBuffersInBacklog(), finished, hasReadView);
	}

	@Override
	public int unsynchronizedGetNumberOfQueuedBuffers() {
		// since we do not synchronize, the size may actually be lower than 0!
		return Math.max(buffers.size(), 0);
	}

	@Override
	public void flush() {
		final boolean notifyDataAvailable;
		lock.lock();
		try {
			if (buffers.isEmpty()) {
				return;
			}
			// if there is more then 1 buffer, we already notified the reader
			// (at the latest when adding the second buffer)
			notifyDataAvailable = !flushRequested && buffers.size() == 1 && buffers.peek().getBufferConsumer().isDataAvailable();
			flushRequested = flushRequested || buffers.size() > 1 || notifyDataAvailable;
		} finally {
			lock.unlock();
		}
		if (notifyDataAvailable) {
			notifyDataAvailable();
		}
	}

	@Override
	protected long getTotalNumberOfBuffers() {
		return totalNumberOfBuffers;
	}

	@Override
	protected long getTotalNumberOfBytes() {
		return totalNumberOfBytes;
	}

	Throwable getFailureCause() {
		return parent.getFailureCause();
	}

	private void updateStatistics(BufferConsumer buffer) {
		totalNumberOfBuffers++;
	}

	private void updateStatistics(Buffer buffer) {
		totalNumberOfBytes += buffer.getSize();
	}

	@GuardedBy("lock")
	private void decreaseBuffersInBacklogUnsafe(boolean isBuffer) {
		assert lock.isHeldByCurrentThread();
		if (isBuffer) {
			buffersInBacklog--;
		}
	}

	/**
	 * Increases the number of non-event buffers by one after adding a non-event
	 * buffer into this subpartition.
	 */
	@GuardedBy("lock")
	private void increaseBuffersInBacklog(BufferConsumer buffer) {
		assert lock.isHeldByCurrentThread();

		if (buffer != null && buffer.isBuffer()) {
			buffersInBacklog++;
		}
	}

	/**
	 * Gets the number of non-event buffers in this subpartition.
	 *
	 * <p><strong>Beware:</strong> This method should only be used in tests in non-concurrent access
	 * scenarios since it does not make any concurrency guarantees.
	 */
	@SuppressWarnings("FieldAccessNotGuarded")
	@VisibleForTesting
	public int getBuffersInBacklog() {
		if (flushRequested || isFinished) {
			return buffersInBacklog;
		} else {
			return Math.max(buffersInBacklog - 1, 0);
		}
	}

	private boolean shouldNotifyDataAvailable() {
		// Notify only when we added first finished buffer.
		return readView != null && !flushRequested && getNumberOfFinishedBuffers() == 1;
	}

	protected void notifyDataAvailable() {
		if (readView != null) {
			readView.notifyDataAvailable();
		}
	}

	private int getNumberOfFinishedBuffers() {
		assert lock.isHeldByCurrentThread();

		// NOTE: isFinished() is not guaranteed to provide the most up-to-date state here
		// worst-case: a single finished buffer sits around until the next flush() call
		// (but we do not offer stronger guarantees anyway)
		if (buffers.size() == 1 && buffers.peekLast().getBufferConsumer().isFinished()) {
			return 1;
		}

		// We assume that only last buffer is not finished.
		return Math.max(0, buffers.size() - 1);
	}
}
