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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.runtime.state.OperatorStreamStateHandle;
import org.apache.flink.runtime.state.StreamStateHandle;
import org.apache.flink.runtime.util.ExecutorThreadFactory;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.flink.configuration.CheckpointingOptions.UNION_LIST_STATE_MERGE_FILE_THRESHOLD;

/**
 * Current default implementation of {@link OperatorStateRepartitioner} that redistributes state in round robin fashion.
 */
@Internal
public class RoundRobinOperatorStateRepartitioner implements OperatorStateRepartitioner {

	private static final Logger LOG = LoggerFactory.getLogger(RoundRobinOperatorStateRepartitioner.class);

	public static final OperatorStateRepartitioner INSTANCE = new RoundRobinOperatorStateRepartitioner();
	private static final boolean OPTIMIZE_MEMORY_USE = false;
	private static final String STATE_MERGE_DIR = "state_merge";

	@Override
	public List<List<OperatorStateHandle>> repartitionState(
			List<List<OperatorStateHandle>> previousParallelSubtaskStates,
			int oldParallelism,
			int newParallelism) {

		Preconditions.checkNotNull(previousParallelSubtaskStates);
		Preconditions.checkArgument(newParallelism > 0);
		Preconditions.checkArgument(previousParallelSubtaskStates.size() == oldParallelism,
			"This method still depends on the order of the new and old operators");

		Configuration config = getConfiguration();

		boolean mergeEnabled = isMergeEnabled(config);
		LOG.info("union list state mergeEnabled : {}", mergeEnabled);

		// Assemble result from all merge maps
		List<List<OperatorStateHandle>> result = new ArrayList<>(newParallelism);

		List<Map<StreamStateHandle, OperatorStateHandle>> mergeMapList;

		// We only round-robin repartition UNION state if new parallelism equals to the old one.
		Map<String, List<Tuple4<StreamStateHandle, OperatorStateHandle.StateMetaInfo, Long, Long>>> unionStates =
			collectUnionStates(previousParallelSubtaskStates);
		OperatorStateHandle mergedOperatorStateHandle = null;
		if (mergeEnabled && !unionStates.isEmpty()) {
			try {
				mergedOperatorStateHandle = mergeToOperatorStateHandle(unionStates, config);
			} catch (IOException | InterruptedException e) {
				throw new FlinkRuntimeException(e);
			}
		}

		if (newParallelism == oldParallelism) {
			if (unionStates.isEmpty()) {
				return previousParallelSubtaskStates;
			}

			// Initialize
			mergeMapList = initMergeMapList(previousParallelSubtaskStates);
		} else {

			// Reorganize: group by (State Name -> StreamStateHandle + Offsets)
			GroupByStateNameResults nameToStateByMode = groupByStateMode(previousParallelSubtaskStates);

			if (OPTIMIZE_MEMORY_USE) {
				previousParallelSubtaskStates.clear(); // free for GC at to cost that old handles are no longer available
			}

			// Do the actual repartitioning for all named states
			mergeMapList =
				repartition(nameToStateByMode, newParallelism);
		}
		if (!mergeEnabled) {
			repartitionUnionState(unionStates, mergeMapList);
		} else if (mergedOperatorStateHandle != null) {
			mergeMapList = repartitionUnionMergedState(mergedOperatorStateHandle, mergeMapList);
		}

		for (int i = 0; i < mergeMapList.size(); ++i) {
			result.add(i, new ArrayList<>(mergeMapList.get(i).values()));
		}

		return result;
	}

	// if unit test, return null
	@Nullable
	private Configuration getConfiguration() {
		final String workingDirectory = System.getenv("PWD");
		if (workingDirectory == null) {
			return null;
		}
		try {
			return GlobalConfiguration.loadConfiguration(workingDirectory);
		} catch (Exception e) {
			LOG.warn("loadConfiguration failed.", e);
		}
		return null;
	}

	private OperatorStateHandle mergeToOperatorStateHandle(
		Map<String, List<Tuple4<StreamStateHandle, OperatorStateHandle.StateMetaInfo, Long, Long>>> unionStates,
		Configuration config) throws IOException, InterruptedException {

		MergeStateTask.MergeStateHandleOutPutWrapper outPutWrapper = new MergeStateTask.MergeStateHandleOutPutWrapper(
			getMergeStatePath(config), getFileThresholdBytes(config));

		long startTime = System.currentTimeMillis();

		int stateHandleCount = unionStates.values().stream().mapToInt(List::size).sum();

		int threadCount = CheckpointingOptions.UNION_LIST_STATE_MERGE_THREAD_COUNT.defaultValue();
		if (config != null) {
			threadCount = config.getInteger(CheckpointingOptions.UNION_LIST_STATE_MERGE_THREAD_COUNT);
		}

		ExecutorService executor = new ThreadPoolExecutor(threadCount, threadCount, 0L, TimeUnit.MILLISECONDS,
			new LinkedBlockingQueue<>(), new ExecutorThreadFactory("merge-state-thread"));
		CompletionService<Integer> completionService = new ExecutorCompletionService<>(executor);

		for (Map.Entry<String, List<Tuple4<StreamStateHandle, OperatorStateHandle.StateMetaInfo, Long, Long>>>
			entry : unionStates.entrySet()) {
			int offsetLength = entry.getValue().stream().mapToInt(tuple -> tuple.f1.getOffsets().length).sum();
			MergeStateTask.MergeStateWrapper mergeStateWrapper =
				new MergeStateTask.MergeStateWrapper(entry.getKey(), outPutWrapper, offsetLength);

			for (Tuple4<StreamStateHandle, OperatorStateHandle.StateMetaInfo, Long, Long> tuple : entry.getValue()) {
				StreamStateHandle streamStateHandle = tuple.f0;
				OperatorStateHandle.StateMetaInfo stateMetaInfo = tuple.f1;
				long metadataLength = tuple.f2;
				long stateEndOffset = tuple.f3;

				MergeStateTask mergeStateTask = new MergeStateTask(mergeStateWrapper, streamStateHandle,
					stateMetaInfo.getOffsets(), (int) metadataLength, stateEndOffset);
				completionService.submit(mergeStateTask);
			}
		}

		for (int i = 0; i < stateHandleCount; i++) {
			try {
				completionService.take().get();
			} catch (ExecutionException e) {
				executor.shutdownNow();
				throw new FlinkRuntimeException("merge state task failed.", e);
			}
		}

		OperatorStateHandle operatorStateHandle = outPutWrapper.getOperatorStateHandle();
		long duration = System.currentTimeMillis() - startTime;
		LOG.info("mergeToOperatorStateHandle duration : {} ms, mergedStateSize : {}",
			duration, operatorStateHandle.getDelegateStateHandle().getStateSize());

		executor.shutdownNow();
		return operatorStateHandle;
	}

	private long getFileThresholdBytes(Configuration config) {
		if (config != null && config.contains(CheckpointingOptions.UNION_LIST_STATE_MERGE_FILE_THRESHOLD)) {
			return config.get(CheckpointingOptions.UNION_LIST_STATE_MERGE_FILE_THRESHOLD).getBytes();
		}
		long fileThresholdBytes = UNION_LIST_STATE_MERGE_FILE_THRESHOLD.defaultValue().getBytes();
		// just for test
		String fileThresholdStr = System.getProperty(UNION_LIST_STATE_MERGE_FILE_THRESHOLD.key());
		if (fileThresholdStr != null) {
			fileThresholdBytes = MemorySize.parse(fileThresholdStr).getBytes();
		}
		return fileThresholdBytes;
	}

	private boolean isMergeEnabled(Configuration config) {
		if (config != null && config.contains(CheckpointingOptions.UNION_LIST_STATE_MERGE_ENABLED)) {
			return config.getBoolean(CheckpointingOptions.UNION_LIST_STATE_MERGE_ENABLED);
		}
		boolean mergeEnabled = CheckpointingOptions.UNION_LIST_STATE_MERGE_ENABLED.defaultValue();
		// just for test
		String mergeEnabledStr = System.getProperty(CheckpointingOptions.UNION_LIST_STATE_MERGE_ENABLED.key());
		if (mergeEnabledStr != null) {
			mergeEnabled = Boolean.parseBoolean(mergeEnabledStr);
		}

		return mergeEnabled;
	}

	private Path getMergeStatePath(Configuration config) {
		String pathString = null;
		if (config != null && config.contains(CheckpointingOptions.CHECKPOINTS_DIRECTORY)) {
			pathString = config.getString(CheckpointingOptions.CHECKPOINTS_DIRECTORY);
		}

		// just for test
		if (pathString == null) {
			pathString = System.getProperty(CheckpointingOptions.CHECKPOINTS_DIRECTORY.key());
		}

		if (pathString == null) {
			throw new IllegalArgumentException(CheckpointingOptions.CHECKPOINTS_DIRECTORY.key() + " must be configured.");
		}

		return new Path(pathString, STATE_MERGE_DIR);
	}

	/**
	 * Init the the list of StreamStateHandle -> OperatorStateHandle map with given parallelSubtaskStates when parallelism not changed.
	 */
	private List<Map<StreamStateHandle, OperatorStateHandle>> initMergeMapList(List<List<OperatorStateHandle>> parallelSubtaskStates) {

		int parallelism = parallelSubtaskStates.size();

		final List<Map<StreamStateHandle, OperatorStateHandle>> mergeMapList = new ArrayList<>(parallelism);

		for (List<OperatorStateHandle> previousParallelSubtaskState : parallelSubtaskStates) {
			mergeMapList.add(previousParallelSubtaskState.stream()
				.collect(Collectors.toMap(OperatorStateHandle::getDelegateStateHandle, Function.identity())));
		}

		return mergeMapList;
	}

	/**
	 * Collect union states from given parallelSubtaskStates.
	 */
	private Map<String, List<Tuple4<StreamStateHandle, OperatorStateHandle.StateMetaInfo, Long, Long>>> collectUnionStates(
		List<List<OperatorStateHandle>> parallelSubtaskStates) {

		Map<String, List<Tuple4<StreamStateHandle, OperatorStateHandle.StateMetaInfo, Long, Long>>> unionStates =
			new HashMap<>(parallelSubtaskStates.size());

		for (List<OperatorStateHandle> subTaskState : parallelSubtaskStates) {
			for (OperatorStateHandle operatorStateHandle : subTaskState) {
				if (operatorStateHandle == null) {
					continue;
				}

				final Set<Map.Entry<String, OperatorStateHandle.StateMetaInfo>> partitionOffsetEntries =
					operatorStateHandle.getStateNameToPartitionOffsets().entrySet();

				NavigableSet<Long> stateStartOffsets = getStateStartOffset(partitionOffsetEntries);
				stateStartOffsets.add(operatorStateHandle.getDelegateStateHandle().getStateSize());
				final long metadataLength = stateStartOffsets.first();

				partitionOffsetEntries.stream()
					.filter(entry -> entry.getValue().getDistributionMode().equals(OperatorStateHandle.Mode.UNION))
					.forEach(entry -> {
						long[] offsets = entry.getValue().getOffsets();
						if (offsets == null || offsets.length == 0) {
							return;
						}

						List<Tuple4<StreamStateHandle, OperatorStateHandle.StateMetaInfo, Long, Long>> stateLocations =
							unionStates.computeIfAbsent(entry.getKey(), k -> new ArrayList<>(parallelSubtaskStates.size() * partitionOffsetEntries.size()));

						Long stateEndOffset = stateStartOffsets.higher(offsets[0]);
						stateLocations.add(Tuple4.of(operatorStateHandle.getDelegateStateHandle(), entry.getValue(), metadataLength, stateEndOffset));
					});

				LOG.debug("stateStartOffset :{}", stateStartOffsets.first());
			}
		}

		return unionStates;
	}

	private NavigableSet<Long> getStateStartOffset(
		Set<Map.Entry<String, OperatorStateHandle.StateMetaInfo>> partitionOffsetEntries) {
		NavigableSet<Long> result = new TreeSet<>();

		for (Map.Entry<String, OperatorStateHandle.StateMetaInfo> entry : partitionOffsetEntries) {
			OperatorStateHandle.StateMetaInfo stateMetaInfo = entry.getValue();
			LOG.debug("state name : {}, offsets : {}, offsets length: {}, mode : {}", entry.getKey(),
				stateMetaInfo.getOffsets(), stateMetaInfo.getOffsets().length,
				stateMetaInfo.getDistributionMode());
			if (stateMetaInfo.getOffsets() == null || stateMetaInfo.getOffsets().length == 0) {
				continue;
			}
			result.add(stateMetaInfo.getOffsets()[0]);
		}
		return result;
	}

	/**
	 * Group by the different named states.
	 */
	@SuppressWarnings("unchecked, rawtype")
	private GroupByStateNameResults groupByStateMode(List<List<OperatorStateHandle>> previousParallelSubtaskStates) {

		//Reorganize: group by (State Name -> StreamStateHandle + StateMetaInfo)
		EnumMap<OperatorStateHandle.Mode,
				Map<String, List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>>>> nameToStateByMode =
				new EnumMap<>(OperatorStateHandle.Mode.class);

		for (OperatorStateHandle.Mode mode : OperatorStateHandle.Mode.values()) {

			nameToStateByMode.put(
					mode,
					new HashMap<>());
		}

		for (List<OperatorStateHandle> previousParallelSubtaskState : previousParallelSubtaskStates) {
			for (OperatorStateHandle operatorStateHandle : previousParallelSubtaskState) {

				if (operatorStateHandle == null) {
					continue;
				}

				final Set<Map.Entry<String, OperatorStateHandle.StateMetaInfo>> partitionOffsetEntries =
					operatorStateHandle.getStateNameToPartitionOffsets().entrySet();

				for (Map.Entry<String, OperatorStateHandle.StateMetaInfo> e : partitionOffsetEntries) {
					OperatorStateHandle.StateMetaInfo metaInfo = e.getValue();

					Map<String, List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>>> nameToState =
						nameToStateByMode.get(metaInfo.getDistributionMode());

					List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>> stateLocations =
						nameToState.computeIfAbsent(
							e.getKey(),
							k -> new ArrayList<>(previousParallelSubtaskStates.size() * partitionOffsetEntries.size()));

					stateLocations.add(Tuple2.of(operatorStateHandle.getDelegateStateHandle(), e.getValue()));
				}
			}
		}

		return new GroupByStateNameResults(nameToStateByMode);
	}

	/**
	 * Repartition all named states.
	 */
	private List<Map<StreamStateHandle, OperatorStateHandle>> repartition(
			GroupByStateNameResults nameToStateByMode,
			int newParallelism) {

		// We will use this to merge w.r.t. StreamStateHandles for each parallel subtask inside the maps
		List<Map<StreamStateHandle, OperatorStateHandle>> mergeMapList = new ArrayList<>(newParallelism);

		// Initialize
		for (int i = 0; i < newParallelism; ++i) {
			mergeMapList.add(new HashMap<>());
		}

		// Start with the state handles we distribute round robin by splitting by offsets
		Map<String, List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>>> nameToDistributeState =
				nameToStateByMode.getByMode(OperatorStateHandle.Mode.SPLIT_DISTRIBUTE);

		repartitionSplitState(nameToDistributeState, newParallelism, mergeMapList);

		// Now we also add the state handles marked for uniform broadcast to all parallel instances
		Map<String, List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>>> nameToBroadcastState =
				nameToStateByMode.getByMode(OperatorStateHandle.Mode.BROADCAST);

		repartitionBroadcastState(nameToBroadcastState, mergeMapList);

		return mergeMapList;
	}

	/**
	 * Repartition SPLIT_DISTRIBUTE state.
	 */
	private void repartitionSplitState(
			Map<String, List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>>> nameToDistributeState,
			int newParallelism,
			List<Map<StreamStateHandle, OperatorStateHandle>> mergeMapList) {

		int startParallelOp = 0;
		// Iterate all named states and repartition one named state at a time per iteration
		for (Map.Entry<String, List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>>> e :
				nameToDistributeState.entrySet()) {

			List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>> current = e.getValue();

			// Determine actual number of partitions for this named state
			int totalPartitions = 0;
			for (Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo> offsets : current) {
				totalPartitions += offsets.f1.getOffsets().length;
			}

			// Repartition the state across the parallel operator instances
			int lstIdx = 0;
			int offsetIdx = 0;
			int baseFraction = totalPartitions / newParallelism;
			int remainder = totalPartitions % newParallelism;

			int newStartParallelOp = startParallelOp;

			for (int i = 0; i < newParallelism; ++i) {

				// Preparation: calculate the actual index considering wrap around
				int parallelOpIdx = (i + startParallelOp) % newParallelism;

				// Now calculate the number of partitions we will assign to the parallel instance in this round ...
				int numberOfPartitionsToAssign = baseFraction;

				// ... and distribute odd partitions while we still have some, one at a time
				if (remainder > 0) {
					++numberOfPartitionsToAssign;
					--remainder;
				} else if (remainder == 0) {
					// We are out of odd partitions now and begin our next redistribution round with the current
					// parallel operator to ensure fair load balance
					newStartParallelOp = parallelOpIdx;
					--remainder;
				}

				// Now start collection the partitions for the parallel instance into this list

				while (numberOfPartitionsToAssign > 0) {
					Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo> handleWithOffsets =
							current.get(lstIdx);

					long[] offsets = handleWithOffsets.f1.getOffsets();
					int remaining = offsets.length - offsetIdx;
					// Repartition offsets
					long[] offs;
					if (remaining > numberOfPartitionsToAssign) {
						offs = Arrays.copyOfRange(offsets, offsetIdx, offsetIdx + numberOfPartitionsToAssign);
						offsetIdx += numberOfPartitionsToAssign;
					} else {
						if (OPTIMIZE_MEMORY_USE) {
							handleWithOffsets.f1 = null; // GC
						}
						offs = Arrays.copyOfRange(offsets, offsetIdx, offsets.length);
						offsetIdx = 0;
						++lstIdx;
					}

					numberOfPartitionsToAssign -= remaining;

					// As a last step we merge partitions that use the same StreamStateHandle in a single
					// OperatorStateHandle
					Map<StreamStateHandle, OperatorStateHandle> mergeMap = mergeMapList.get(parallelOpIdx);
					OperatorStateHandle operatorStateHandle = mergeMap.get(handleWithOffsets.f0);
					if (operatorStateHandle == null) {
						operatorStateHandle = new OperatorStreamStateHandle(
							new HashMap<>(nameToDistributeState.size()),
							handleWithOffsets.f0);
						mergeMap.put(handleWithOffsets.f0, operatorStateHandle);
					}
					operatorStateHandle.getStateNameToPartitionOffsets().put(
							e.getKey(),
							new OperatorStateHandle.StateMetaInfo(offs, OperatorStateHandle.Mode.SPLIT_DISTRIBUTE));
				}
			}
			startParallelOp = newStartParallelOp;
			e.setValue(null);
		}
	}

	/**
	 * Repartition merged union list state to subtask,and remove the existing union list state from
	 * the assigned operator state handle, but do not modify the previous assigned operator state
	 * handle object. Notice that the operator state handle object may be reused by the internal
	 * fail over.
	 *
	 * @param mergedOperatorStateHandle
	 * @param mergeMapList
	 * @return
	 */
	@VisibleForTesting
	protected List<Map<StreamStateHandle, OperatorStateHandle>> repartitionUnionMergedState(
		OperatorStateHandle mergedOperatorStateHandle,
		List<Map<StreamStateHandle, OperatorStateHandle>> mergeMapList) {
		List<Map<StreamStateHandle, OperatorStateHandle>> finalMapList =
				new ArrayList<>(mergeMapList.size());

		Set<String> unionStateName =
				mergedOperatorStateHandle.getStateNameToPartitionOffsets().keySet();
		for (Map<StreamStateHandle, OperatorStateHandle> mergeMap : mergeMapList) {
			Map<StreamStateHandle, OperatorStateHandle> finalMap = new HashMap<>();
			for (Map.Entry<StreamStateHandle, OperatorStateHandle> mergeMapEntry :
					mergeMap.entrySet()) {
				Map<String, OperatorStateHandle.StateMetaInfo> stateNameToPartitionOffsets =
						mergeMapEntry.getValue().getStateNameToPartitionOffsets();
				Map<String, OperatorStateHandle.StateMetaInfo> finalStateNameToPartitionOffsets =
						new HashMap<>();

				for (Map.Entry<String, OperatorStateHandle.StateMetaInfo>
						stateNameToPartitionOffsetsEntry : stateNameToPartitionOffsets.entrySet()) {
					if (!unionStateName.contains(stateNameToPartitionOffsetsEntry.getKey())) {
						finalStateNameToPartitionOffsets.put(
								stateNameToPartitionOffsetsEntry.getKey(),
								stateNameToPartitionOffsetsEntry.getValue());
					}
				}
				if (finalStateNameToPartitionOffsets.size() > 0) {
					OperatorStateHandle finalOperatorStateHandle =
							new OperatorStreamStateHandle(
									finalStateNameToPartitionOffsets, mergeMapEntry.getKey());
					finalMap.put(mergeMapEntry.getKey(), finalOperatorStateHandle);
				}
			}
			finalMap.put(
					mergedOperatorStateHandle.getDelegateStateHandle(), mergedOperatorStateHandle);
			finalMapList.add(finalMap);
		}

		return finalMapList;
	}

	/**
	 * Repartition UNION state.
	 */
	private void repartitionUnionState(
		Map<String, List<Tuple4<StreamStateHandle, OperatorStateHandle.StateMetaInfo, Long, Long>>> unionState,
		List<Map<StreamStateHandle, OperatorStateHandle>> mergeMapList) {

		for (Map<StreamStateHandle, OperatorStateHandle> mergeMap : mergeMapList) {
			for (Map.Entry<String, List<Tuple4<StreamStateHandle, OperatorStateHandle.StateMetaInfo, Long, Long>>> e :
				unionState.entrySet()) {
				for (Tuple4<StreamStateHandle, OperatorStateHandle.StateMetaInfo, Long, Long> handleWithMetaInfo : e.getValue()) {
					OperatorStateHandle operatorStateHandle = mergeMap.get(handleWithMetaInfo.f0);
					if (operatorStateHandle == null) {
						operatorStateHandle = new OperatorStreamStateHandle(
							new HashMap<>(unionState.size()),
							handleWithMetaInfo.f0);
						mergeMap.put(handleWithMetaInfo.f0, operatorStateHandle);
					}
					operatorStateHandle.getStateNameToPartitionOffsets().put(e.getKey(), handleWithMetaInfo.f1);
				}
			}
		}
	}

	/**
	 * Repartition BROADCAST state.
	 */
	private void repartitionBroadcastState(
			Map<String, List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>>> broadcastState,
			List<Map<StreamStateHandle, OperatorStateHandle>> mergeMapList) {

		int newParallelism = mergeMapList.size();
		for (int i = 0; i < newParallelism; ++i) {

			final Map<StreamStateHandle, OperatorStateHandle> mergeMap = mergeMapList.get(i);

			// for each name, pick the i-th entry
			for (Map.Entry<String, List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>>> e :
					broadcastState.entrySet()) {

				int previousParallelism = e.getValue().size();

				Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo> handleWithMetaInfo =
					e.getValue().get(i % previousParallelism);

				OperatorStateHandle operatorStateHandle = mergeMap.get(handleWithMetaInfo.f0);
				if (operatorStateHandle == null) {
					operatorStateHandle = new OperatorStreamStateHandle(
						new HashMap<>(broadcastState.size()),
						handleWithMetaInfo.f0);
					mergeMap.put(handleWithMetaInfo.f0, operatorStateHandle);
				}
				operatorStateHandle.getStateNameToPartitionOffsets().put(e.getKey(), handleWithMetaInfo.f1);
			}
		}
	}

	private static final class GroupByStateNameResults {
		private final EnumMap<OperatorStateHandle.Mode,
				Map<String, List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>>>> byMode;

		GroupByStateNameResults(
				EnumMap<OperatorStateHandle.Mode,
						Map<String, List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>>>> byMode) {
			this.byMode = Preconditions.checkNotNull(byMode);
		}

		public Map<String, List<Tuple2<StreamStateHandle, OperatorStateHandle.StateMetaInfo>>> getByMode(
				OperatorStateHandle.Mode mode) {
			return byMode.get(mode);
		}
	}
}
