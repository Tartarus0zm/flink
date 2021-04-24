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

package org.apache.flink.table.runtime.operators.window;

import org.apache.flink.api.common.state.State;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.state.internal.InternalValueState;
import org.apache.flink.streaming.api.operators.TimestampedCollector;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.JoinedRow;
import org.apache.flink.table.dataformat.util.BaseRowUtil;
import org.apache.flink.table.runtime.dataview.PerWindowStateDataViewStore;
import org.apache.flink.table.runtime.generated.GeneratedNamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.bundle.trigger.CountBundleTrigger;
import org.apache.flink.table.runtime.operators.window.assigners.WindowAssigner;
import org.apache.flink.table.runtime.operators.window.internal.InternalWindowProcessFunction;
import org.apache.flink.table.runtime.operators.window.triggers.Trigger;
import org.apache.flink.table.runtime.typeutils.BaseRowSerializer;
import org.apache.flink.table.types.logical.LogicalType;

import org.apache.commons.lang3.ArrayUtils;

import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

import static java.util.Objects.requireNonNull;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A {@link GlobalAggregateWindowOperator} for Two-stage grouped window aggregates.
 *
 * <p>Global window use localAggWindowAggregator to merge data that received from local window.
 *
 * @param <K> The type of key returned by the {@code KeySelector}.
 * @param <W> The type of {@code Window} that the {@code WindowAssigner} assigns.
 */
public class GlobalAggregateWindowOperator<K, W extends Window> extends LocalGlobalAggregateWindowOperator<K, W> {

	private static final long serialVersionUID = 1L;

	private NamespaceAggsHandleFunction<W> localAggWindowAggregator;
	private NamespaceAggsHandleFunction<W> globalAggWindowAggregator;
	private GeneratedNamespaceAggsHandleFunction<W> localGeneratedAggWindowAggregator;
	private GeneratedNamespaceAggsHandleFunction<W> globalGeneratedAggWindowAggregator;

	/** only for global window agg. */
	private transient InternalValueState<K, W, BaseRow> windowState;
	private transient InternalValueState<K, W, BaseRow> previousState;

	/**
	 * The util to compare two BaseRow equals to each other.
	 * As different BaseRow can't be equals directly, we use a code generated util to handle this.
	 */
	protected RecordEqualiser equaliser;
	private GeneratedRecordEqualiser generatedEqualiser;

	GlobalAggregateWindowOperator(
		GeneratedNamespaceAggsHandleFunction<W> localGeneratedAggWindowAggregator,
		GeneratedNamespaceAggsHandleFunction<W> globalGeneratedAggWindowAggregator,
		GeneratedRecordEqualiser generatedEqualiser,
		WindowAssigner<W> windowAssigner,
		Trigger<W> trigger,
		TypeSerializer<W> windowSerializer,
		LogicalType[] inputFieldTypes,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes,
		int rowtimeIndex,
		boolean sendRetraction,
		long allowedLateness,
		CountBundleTrigger countBundleTrigger) {
		super(windowAssigner,
			trigger,
			windowSerializer,
			inputFieldTypes,
			accumulatorTypes,
			aggResultTypes,
			windowPropertyTypes,
			rowtimeIndex,
			sendRetraction,
			allowedLateness,
			countBundleTrigger);
		this.localGeneratedAggWindowAggregator = localGeneratedAggWindowAggregator;
		this.globalGeneratedAggWindowAggregator = globalGeneratedAggWindowAggregator;
		this.generatedEqualiser = checkNotNull(generatedEqualiser);
	}

	@Override
	public void open() throws Exception {
		super.open();

		collector = new TimestampedCollector<>(output);
		collector.eraseTimestamp();

		internalTimerService = getInternalTimerService("global-window-timers", windowSerializer, this);

		triggerContext = new TriggerContext();
		triggerContext.open();

		StateDescriptor<ValueState<BaseRow>, BaseRow> windowStateDescriptor = new ValueStateDescriptor<>(
				"global-window-aggs",
				new BaseRowSerializer(getExecutionConfig(), accumulatorTypes));
		this.windowState = (InternalValueState<K, W, BaseRow>) getOrCreateKeyedState(windowSerializer, windowStateDescriptor);

		if (sendRetraction) {
			LogicalType[] valueTypes = ArrayUtils.addAll(aggResultTypes, windowPropertyTypes);
			StateDescriptor<ValueState<BaseRow>, BaseRow> previousStateDescriptor = new ValueStateDescriptor<>(
					"global-previous-aggs",
					new BaseRowSerializer(getExecutionConfig(), valueTypes));
			this.previousState = (InternalValueState<K, W, BaseRow>) getOrCreateKeyedState(windowSerializer, previousStateDescriptor);
		}

		compileGeneratedCode();

		GlobalWindowContext windowContext = new GlobalWindowContext();
		//localAggWindowAggregator only use for meger local agg value.
		localAggWindowAggregator.open(new PerWindowStateDataViewStore(
			getKeyedStateBackend(),
			windowSerializer,
			getRuntimeContext()));

		globalAggWindowAggregator.open(new PerWindowStateDataViewStore(
			getKeyedStateBackend(),
			windowSerializer,
			getRuntimeContext()));

		initAndOpenWindowFunction(globalAggWindowAggregator, windowContext);

		registeMetrics();
		reuseOutput = new JoinedRow();
		initializeMiniBatchCache();
	}

	@Override
	protected void compileGeneratedCode() {
		// compile aggregator
		if (localGeneratedAggWindowAggregator != null) {
			localAggWindowAggregator =
				localGeneratedAggWindowAggregator.newInstance(getRuntimeContext().getUserCodeClassLoader());
		}

		if (globalGeneratedAggWindowAggregator != null) {
			globalAggWindowAggregator =
				globalGeneratedAggWindowAggregator.newInstance(getRuntimeContext().getUserCodeClassLoader());
		}

		// compile equaliser
		if (generatedEqualiser != null) {
			equaliser = generatedEqualiser.newInstance(getRuntimeContext().getUserCodeClassLoader());
		}
	}

	@Override
	public void processElement(StreamRecord<BaseRow> record) throws Exception {
		BaseRow inputRow = record.getValue();
		long timestamp;
		if (windowAssigner.isEventTime()) {
			timestamp = record.getTimestamp();
		} else {
			throw new UnsupportedOperationException("Two-Stage window not support proc-time now!");
		}

		// the windows which the input row should be placed into
		Collection<W> affectedWindows = windowFunction.assignStateNamespace(inputRow, timestamp);
		boolean isElementDropped = true;
		for (W window : affectedWindows) {
			isElementDropped = false;
			BaseRow acc;
			Map<K, BaseRow> keyAccMap = accBuffer.get(window);
			if (keyAccMap == null) {
				keyAccMap = new HashMap<>();
				accBuffer.put(window, keyAccMap);
				acc = localAggWindowAggregator.createAccumulators();
			} else {
				acc = keyAccMap.get(getCurrentKey());
				if (acc == null) {
					acc = localAggWindowAggregator.createAccumulators();
				}
			}

			if (BaseRowUtil.isAccumulateMsg(inputRow)) {
				localAggWindowAggregator.setAccumulators(window, acc);
				localAggWindowAggregator.merge(window, inputRow);
			} else {
				globalAggWindowAggregator.setAccumulators(window, acc);
				globalAggWindowAggregator.retract(inputRow);
			}

			acc = localAggWindowAggregator.getAccumulators();
			keyAccMap.put((K) getCurrentKey(), acc);
		}

		numOfElements++;
		countBundleTrigger.onElement(inputRow);

		// the actual window which the input row is belongs to
		Collection<W> actualWindows = windowFunction.assignActualWindows(inputRow, timestamp);
		for (W window : actualWindows) {
			isElementDropped = false;
			triggerContext.window = window;
			boolean triggerResult = triggerContext.onElement(inputRow, timestamp);
			if (triggerResult) {
				emitWindowResult(window);
			}
			// register a clean up timer for the window
			registerCleanupTimer(window);
		}

		if (isElementDropped) {
			// markEvent will increase numLateRecordsDropped
			lateRecordsDroppedRate.markEvent();
			// Record the delay time of recently dropped data
			droppedDelayTime.update(internalTimerService.currentWatermark() - timestamp);
		}
	}

	@Override
	protected void emitWindowResult(W window) throws Exception {
		windowFunction.prepareAggregateAccumulatorForEmit(window);
		BaseRow aggResult;
		Map<K, BaseRow> keyAccMap = accBuffer.get(window);
		if (keyAccMap == null || !keyAccMap.containsKey((K) getCurrentKey())) {
			aggResult = globalAggWindowAggregator.getValue(window);
		} else {
			BaseRow bundleAcc = keyAccMap.get((K) getCurrentKey());
			globalAggWindowAggregator.merge(window, bundleAcc);
			windowState.update(globalAggWindowAggregator.getAccumulators());
			aggResult = globalAggWindowAggregator.getValue(window);
			keyAccMap.remove((K) getCurrentKey());
		}
		if (sendRetraction) {
			previousState.setCurrentNamespace(window);
			BaseRow previousAggResult = previousState.value();

			// has emitted result for the window
			if (previousAggResult != null) {
				// current agg is not equal to the previous emitted, should emit retract
				if (!equaliser.equalsWithoutHeader(aggResult, previousAggResult)) {
					reuseOutput.replace((BaseRow) getCurrentKey(), previousAggResult);
					BaseRowUtil.setRetract(reuseOutput);
					// send retraction
					collector.collect(reuseOutput);
					// send accumulate
					reuseOutput.replace((BaseRow) getCurrentKey(), aggResult);
					BaseRowUtil.setAccumulate(reuseOutput);
					collector.collect(reuseOutput);
					// update previousState
					previousState.update(aggResult);
				}
				// if the previous agg equals to the current agg, no need to send retract and accumulate
			}
			// the first fire for the window, only send accumulate
			else {
				// send accumulate
				reuseOutput.replace((BaseRow) getCurrentKey(), aggResult);
				BaseRowUtil.setAccumulate(reuseOutput);
				collector.collect(reuseOutput);
				// update previousState
				previousState.update(aggResult);
			}
		} else {
			reuseOutput.replace((BaseRow) getCurrentKey(), aggResult);
			// no need to set header
			collector.collect(reuseOutput);
		}
	}

	/**
	 * update the bundle data to state.
	 */
	@Override
	public void finishBundle() throws Exception {
		Object currentKey = getCurrentKey();
		if (!accBuffer.isEmpty()) {
			numOfElements = 0;
		}
		Iterator<Map.Entry<W, Map<K, BaseRow>>> localAggAccIterator = accBuffer.entrySet().iterator();
		while (localAggAccIterator.hasNext()) {
			Map.Entry<W, Map<K, BaseRow>> accBufferEntry = localAggAccIterator.next();
			W window = accBufferEntry.getKey();
			Iterator<Map.Entry<K, BaseRow>> keyAccIterator = accBufferEntry.getValue().entrySet().iterator();
			while (keyAccIterator.hasNext()) {
				Map.Entry<K, BaseRow> keyAccEntry = keyAccIterator.next();
				setCurrentKey(keyAccEntry.getKey());
				windowState.setCurrentNamespace(window);
				BaseRow windowStateAcc = windowState.value();
				if (windowStateAcc == null) {
					windowStateAcc = globalAggWindowAggregator.createAccumulators();
				}
				globalAggWindowAggregator.setAccumulators(window, windowStateAcc);
				globalAggWindowAggregator.merge(window, keyAccEntry.getValue());
				windowState.update(globalAggWindowAggregator.getAccumulators());
				keyAccIterator.remove();
			}
			localAggAccIterator.remove();
		}
		if (currentKey != null) {
			setCurrentKey(currentKey);
		}
		countBundleTrigger.reset();
	}

	@Override
	public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
		finishBundle();
		super.prepareSnapshotPreBarrier(checkpointId);
	}

	@Override
	public void closeWindowAggregator() throws Exception {
		localAggWindowAggregator.close();
		globalAggWindowAggregator.close();
	}

	@Override
	public void operatorClearWindowState(W window) throws Exception {
		localAggWindowAggregator.cleanup(window);
		globalAggWindowAggregator.cleanup(window);
	}

	/**
	 * Context of window.
	 */
	private class GlobalWindowContext implements InternalWindowProcessFunction.Context<K, W> {

		@Override
		public <S extends State> S getPartitionedState(
			StateDescriptor<S, ?> stateDescriptor) throws Exception {
			requireNonNull(stateDescriptor, "The state properties must not be null");
			return GlobalAggregateWindowOperator.this.getPartitionedState(stateDescriptor);
		}

		@Override
		public K currentKey() {
			return GlobalAggregateWindowOperator.this.currentKey();
		}

		@Override
		public long currentProcessingTime() {
			return internalTimerService.currentProcessingTime();
		}

		@Override
		public long currentWatermark() {
			return internalTimerService.currentWatermark();
		}

		@Override
		public BaseRow getWindowAccumulators(W window) throws Exception {
			windowState.setCurrentNamespace(window);
			return windowState.value();
		}

		@Override
		public void setWindowAccumulators(W window, BaseRow acc) throws Exception {
			windowState.setCurrentNamespace(window);
			windowState.update(acc);
		}

		@Override
		public void clearWindowState(W window) throws Exception {
			windowState.setCurrentNamespace(window);
			windowState.clear();
			operatorClearWindowState(window);
		}

		@Override
		public void clearPreviousState(W window) throws Exception {
			if (previousState != null) {
				previousState.setCurrentNamespace(window);
				previousState.clear();
			}
		}

		@Override
		public void clearTrigger(W window) throws Exception {
			triggerContext.window = window;
			triggerContext.clear();
		}

		@Override
		public void deleteCleanupTimer(W window) throws Exception {
			long cleanupTime = cleanupTime(window);
			if (cleanupTime == Long.MAX_VALUE) {
				// no need to clean up because we didn't set one
				return;
			}
			if (windowAssigner.isEventTime()) {
				triggerContext.deleteEventTimeTimer(cleanupTime);
			} else {
				triggerContext.deleteProcessingTimeTimer(cleanupTime);
			}
		}

		@Override
		public void onMerge(W newWindow, Collection<W> mergedWindows) throws Exception {
			triggerContext.window = newWindow;
			triggerContext.mergedWindows = mergedWindows;
			triggerContext.onMerge();
		}
	}
}
