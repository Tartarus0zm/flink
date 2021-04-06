/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.checkpoint;

import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.memory.DataInputViewStreamWrapper;
import org.apache.flink.core.memory.DataOutputViewStreamWrapper;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.runtime.state.OperatorStreamStateHandle;
import org.apache.flink.runtime.state.StreamStateHandle;
import org.apache.flink.runtime.state.filesystem.FsCheckpointStreamFactory;
import org.apache.flink.util.FlinkRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The Task of merge union list state.
 */
public class MergeStateTask implements Callable<Integer> {

	private static final Logger LOG = LoggerFactory.getLogger(MergeStateTask.class);

	public final static Integer NORMAL_CODE = 0;

	private final static Lock LOCK = new ReentrantLock();

	private final MergeStateWrapper mergeStateWrapper;

	private final StreamStateHandle streamStateHandle;

	private final long[] inputOffsets;

	private final int metadataLength;

	private final long stateEndOffset;

	public MergeStateTask(
		MergeStateWrapper mergeStateWrapper,
		StreamStateHandle streamStateHandle,
		long[] inputOffsets,
		int metadataLength,
		long stateEndOffset) {
		this.mergeStateWrapper = mergeStateWrapper;
		this.streamStateHandle = streamStateHandle;
		this.inputOffsets = inputOffsets;
		this.metadataLength = metadataLength;
		this.stateEndOffset = stateEndOffset;
	}

	@Override
	public Integer call() {
		try {
			FSDataInputStream inputStream = streamStateHandle.openInputStream();
			DataInputViewStreamWrapper inputView = new DataInputViewStreamWrapper(inputStream);

			// 1. init metadata, just once
			if (!mergeStateWrapper.hasInitiated()) {
				if (LOCK.tryLock()) {
					try {
						if (!mergeStateWrapper.hasInitiated()) {
							mergeStateWrapper.initializeCompletion();
							mergeStateWrapper.getOutputView().write(inputView, metadataLength);
						}
					} catch (IOException e) {
						throw new FlinkRuntimeException("merge metadata failed, streamStateHandle : " + streamStateHandle, e);
					} finally {
						LOCK.unlock();
					}
				}
			}

			// 2. read state data
			long startOffset = inputOffsets[0];
			int dataLength = (int) (stateEndOffset - startOffset);
			inputStream.seek(startOffset);

			byte[] stateData = new byte[dataLength];
			inputView.readFully(stateData);

			// 3. write state data
			LOCK.lock();
			try {
				mergeStateWrapper.updateOffsets(inputOffsets);
				mergeStateWrapper.getOutputView().write(stateData);
			} catch (Exception e) {
				throw new FlinkRuntimeException("merge state data failed, streamStateHandle : " + streamStateHandle, e);
			} finally {
				LOCK.unlock();
			}
		} catch (Exception e) {
			throw new FlinkRuntimeException("merge state failed, streamStateHandle : " + streamStateHandle, e);
		}
		return NORMAL_CODE;
	}

	public static final class MergeStateHandleOutPutWrapper {

		private final FsCheckpointStreamFactory.FsCheckpointStateOutputStream dataStream;

		private final DataOutputViewStreamWrapper outputView;

		private final Map<String, OperatorStateHandle.StateMetaInfo> mergedStateNameToPartitionOffsets;

		private volatile boolean init;

		public MergeStateHandleOutPutWrapper(Path mergeStatePath, long fileThresholdBytes) throws IOException {
			this.dataStream = new FsCheckpointStreamFactory.FsCheckpointStateOutputStream(
				mergeStatePath, mergeStatePath.getFileSystem(), (int) fileThresholdBytes, (int) fileThresholdBytes);
			this.outputView = new DataOutputViewStreamWrapper(dataStream);
			this.init = false;
			this.mergedStateNameToPartitionOffsets = new HashMap<>();
		}

		private void putState(String stateName, OperatorStateHandle.StateMetaInfo stateMetaInfo){
			this.mergedStateNameToPartitionOffsets.put(stateName, stateMetaInfo);
		}

		public OperatorStateHandle getOperatorStateHandle() throws IOException {
			StreamStateHandle streamStateHandle = dataStream.closeAndGetHandle();
			LOG.info("merged streamStateHandle : {}.", streamStateHandle);
			assert streamStateHandle != null;
			return new OperatorStreamStateHandle(mergedStateNameToPartitionOffsets, streamStateHandle);
		}

		public boolean hasInitiated() {
			return init;
		}

		public void initializeCompletion() {
			this.init = true;
		}

		public int getSize() {
			return outputView.size();
		}

		public DataOutputViewStreamWrapper getOutputView() {
			return outputView;
		}
	}

	public static final class MergeStateWrapper {

		private final String stateName;

		private final MergeStateHandleOutPutWrapper outPutWrapper;

		private final long[] offsets;

		private int offsetIndex;

		public MergeStateWrapper(String stateName, MergeStateHandleOutPutWrapper outPutWrapper, int offsetLength) {
			this.stateName = stateName;
			this.outPutWrapper = outPutWrapper;
			this.offsets = new long[offsetLength];
			this.offsetIndex = 0;

			OperatorStateHandle.StateMetaInfo stateMetaInfo =
				new OperatorStateHandle.StateMetaInfo(offsets, OperatorStateHandle.Mode.UNION);
			this.outPutWrapper.putState(stateName, stateMetaInfo);
		}

		public String getStateName() {
			return stateName;
		}

		private void updateOffsets(long[] inputOffsets) {
			long startOffset = inputOffsets[0];
			int baseOffset = outPutWrapper.getSize();
			// update offsets
			for (long inputOffset : inputOffsets) {
				offsets[offsetIndex++] = baseOffset + inputOffset - startOffset;
			}
		}

		public long[] getOffsets() {
			return offsets;
		}

		public boolean hasInitiated() {
			return outPutWrapper.hasInitiated();
		}

		public void initializeCompletion() {
			outPutWrapper.initializeCompletion();
		}

		public DataOutputViewStreamWrapper getOutputView() {
			return outPutWrapper.getOutputView();
		}

	}
}
