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

import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.State;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.TimestampedCollector;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.JoinedRow;
import org.apache.flink.table.dataformat.util.BaseRowUtil;
import org.apache.flink.table.dataview.ListViewTypeInfo;
import org.apache.flink.table.dataview.MapViewTypeInfo;
import org.apache.flink.table.runtime.dataview.StateDataViewStore;
import org.apache.flink.table.runtime.dataview.StateListView;
import org.apache.flink.table.runtime.dataview.StateMapView;
import org.apache.flink.table.runtime.generated.GeneratedNamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.bundle.trigger.CountBundleTrigger;
import org.apache.flink.table.runtime.operators.window.assigners.WindowAssigner;
import org.apache.flink.table.runtime.operators.window.internal.InternalWindowProcessFunction;
import org.apache.flink.table.runtime.operators.window.triggers.Trigger;
import org.apache.flink.table.types.logical.LogicalType;

import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A {@link LocalAggregateWindowOperator} for Two-stage grouped window aggregates.
 *
 * <p>Local window not use state.
 *
 * <p>The data will be sent to the global window if the following conditions are met:
 * 1.The watermark at the end of the window arrives.
 * 2.When checkpoint is triggered.
 * 3.Triggered by the size of the mini-batch.
 *
 * @param <K> The type of key returned by the {@code KeySelector}.
 * @param <W> The type of {@code Window} that the {@code WindowAssigner} assigns.
 */
public class LocalAggregateWindowOperator<K, W extends Window> extends LocalGlobalAggregateWindowOperator<K, W> {

	private static final long serialVersionUID = 1L;

	private NamespaceAggsHandleFunction<W> localAggWindowAggregator;
	private GeneratedNamespaceAggsHandleFunction<W> localGeneratedAggWindowAggregator;

	private transient K currentKey;
	private transient long currentWatermark;

	LocalAggregateWindowOperator(
			GeneratedNamespaceAggsHandleFunction<W> localGeneratedAggWindowAggregator,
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
		this.generatedEqualiser = checkNotNull(generatedEqualiser);
	}

	LocalAggregateWindowOperator(
		NamespaceAggsHandleFunction<W> localAggWindowAggregator,
		RecordEqualiser equaliser,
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
		this.localAggWindowAggregator = localAggWindowAggregator;
		this.equaliser = checkNotNull(equaliser);
	}

	@Override
	public void open() throws Exception {
		super.open();

		collector = new TimestampedCollector<>(output);
		collector.eraseTimestamp();

		internalTimerService = getInternalTimerService("local-window-timers", windowSerializer, this);

		triggerContext = new LocalTriggerContext();
		triggerContext.open();

		compileGeneratedCode();

		LocalWindowContext windowContext = new LocalWindowContext();
		localAggWindowAggregator.open(new LocalAggregatePerWindowStateDataViewStore(getRuntimeContext()));

		initAndOpenWindowFunction(localAggWindowAggregator, windowContext);
		//local window agg not use Timer & TimerService.
		currentWatermark = Long.MIN_VALUE;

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

		// compile equaliser
		if (generatedEqualiser != null) {
			equaliser = generatedEqualiser.newInstance(getRuntimeContext().getUserCodeClassLoader());
		}
	}

	@Override
	@SuppressWarnings({"unchecked", "rawtypes"})
	public void setCurrentKey(Object key) {
		currentKey = (K) key;
	}

	@Override
	@SuppressWarnings({"unchecked", "rawtypes"})
	public K getCurrentKey() {
		return currentKey;
	}

	@Override
	public void processElement(StreamRecord<BaseRow> record) throws Exception {
		BaseRow inputRow = record.getValue();
		long timestamp;
		if (windowAssigner.isEventTime()) {
			timestamp = inputRow.getTimestamp(rowtimeIndex, 0).getMillisecond();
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
			localAggWindowAggregator.setAccumulators(window, acc);

			if (BaseRowUtil.isAccumulateMsg(inputRow)) {
				localAggWindowAggregator.accumulate(inputRow);
			} else {
				localAggWindowAggregator.retract(inputRow);
			}
			acc = localAggWindowAggregator.getAccumulators();
			keyAccMap.put(getCurrentKey(), acc);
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
		}

		if (isElementDropped) {
			// markEvent will increase numLateRecordsDropped
			lateRecordsDroppedRate.markEvent();
			// Record the delay time of recently dropped data
			droppedDelayTime.update(currentWatermark - timestamp);
		}
	}

	@Override
	public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
		finishBundle();
		super.prepareSnapshotPreBarrier(checkpointId);
	}

	@Override
	public void processWatermark(Watermark mark) throws Exception {
		currentWatermark = mark.getTimestamp();
		Iterator<Map.Entry<W, Map<K, BaseRow>>> accIterator = accBuffer.entrySet().iterator();
		while (accIterator.hasNext()) {
			Map.Entry<W, Map<K, BaseRow>> windowEntry = accIterator.next();
			W window = windowEntry.getKey();
			if (window.maxTimestamp() <= currentWatermark) {
				Iterator<Map.Entry<K, BaseRow>> keyAndAccIterator = windowEntry.getValue().entrySet().iterator();
				while (keyAndAccIterator.hasNext()) {
					Map.Entry<K, BaseRow> keyAndAccEntry = keyAndAccIterator.next();
					emitWindowPartialResult(keyAndAccEntry.getKey(), window, keyAndAccEntry.getValue());
					keyAndAccIterator.remove();
				}
				accIterator.remove();
			} else {
				break;
			}
		}
		super.processWatermark(mark);
	}

	/**
	 * send data to global agg window.
	 */
	@Override
	public void finishBundle() throws Exception {
		Iterator<Map.Entry<W, Map<K, BaseRow>>> accIterator = accBuffer.entrySet().iterator();
		if (!accBuffer.isEmpty()) {
			numOfElements = 0;
		}
		while (accIterator.hasNext()) {
			Map.Entry<W, Map<K, BaseRow>> windowEntry = accIterator.next();
			W window = windowEntry.getKey();
			Iterator<Map.Entry<K, BaseRow>> keyAndAccIterator = windowEntry.getValue().entrySet().iterator();
			while (keyAndAccIterator.hasNext()) {
				Map.Entry<K, BaseRow> keyAndAccEntry = keyAndAccIterator.next();
				emitWindowPartialResult(keyAndAccEntry.getKey(), window, keyAndAccEntry.getValue());
				keyAndAccIterator.remove();
			}
			accIterator.remove();
		}
		countBundleTrigger.reset();
	}

	/**
	 * send incr acc to downstream, no retraction.
	 */
	@Override
	protected void emitWindowResult(W window) throws Exception {
		Map<K, BaseRow> keyAccMap = accBuffer.get(window);
		BaseRow aggAcc = keyAccMap.get(getCurrentKey());

		collector.setAbsoluteTimestamp(window.maxTimestamp());

		reuseOutput.replace((BaseRow) getCurrentKey(), aggAcc);
		// no need to set header
		collector.collect(reuseOutput);
		keyAccMap.remove(getCurrentKey());
	}

	private void emitWindowPartialResult(K key, W window, BaseRow aggAcc) {
		collector.setAbsoluteTimestamp(window.maxTimestamp());

		reuseOutput.replace((BaseRow) key, aggAcc);
		// no need to set header
		collector.collect(reuseOutput);
	}

	@Override
	public void closeWindowAggregator() throws Exception {
		localAggWindowAggregator.close();
	}

	@Override
	public void operatorClearWindowState(W window) throws Exception {
		localAggWindowAggregator.cleanup(window);
	}

	@Override
	public void snapshotState(StateSnapshotContext context) throws Exception {
		// ignore checkpoint state
	}

	/**
	 * Context of window.
	 */
	private class LocalWindowContext implements InternalWindowProcessFunction.Context<K, W> {

		@Override
		public <S extends State> S getPartitionedState(
			StateDescriptor<S, ?> stateDescriptor) throws Exception {
			throw new UnsupportedOperationException("window local global agg operator not support partition state now!");
		}

		@Override
		public K currentKey() {
			return getCurrentKey();
		}

		@Override
		public long currentProcessingTime() {
			return internalTimerService.currentProcessingTime();
		}

		@Override
		public long currentWatermark() {
			return currentWatermark;
		}

		@Override
		public BaseRow getWindowAccumulators(W window) throws Exception {
			Map<K, BaseRow> accCache = accBuffer.get(window);
			if (accCache == null) {
				throw new RuntimeException(
					"getWindowAccumulators: local window agg's accBuffer not contains window: " + window);
			}
			return accCache.get(getCurrentKey());
		}

		@Override
		public void setWindowAccumulators(W window, BaseRow acc) throws Exception {
			Map<K, BaseRow> accCache = accBuffer.get(window);
			if (accCache == null) {
				throw new RuntimeException(
					"setWindowAccumulators: local window agg's accBuffer not contains window: " + window);
			}
			accCache.put(getCurrentKey(), acc);
		}

		@Override
		public void clearWindowState(W window) throws Exception {
			accBuffer.remove(window);
			operatorClearWindowState(window);
		}

		@Override
		public void clearPreviousState(W window) throws Exception {
			// do nothing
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

	/**
	 * {@code TriggerContext} is a utility for handling {@code Trigger} invocations. It can be
	 * reused
	 * by setting the {@code key} and {@code window} fields. No internal state must be kept in
	 * the {@code TriggerContext}
	 */
	protected class LocalTriggerContext extends TriggerContext {

		@Override
		public void registerEventTimeTimer(long time) {
			// do nothing
		}

		@Override
		public void deleteEventTimeTimer(long time) {
			// do nothing
		}
	}

	/**
	 * An implementation of StateDataViewStore for local window aggregates.
	 * Local window not use state, this is an empty implementation.
	 */
	private class LocalAggregatePerWindowStateDataViewStore implements StateDataViewStore {

		private final RuntimeContext ctx;

		protected LocalAggregatePerWindowStateDataViewStore(RuntimeContext ctx) {
			this.ctx = ctx;
		}

		@Override
		public <N, UK, UV> StateMapView<N, UK, UV> getStateMapView(String stateName, MapViewTypeInfo<UK, UV> mapViewTypeInfo) throws Exception {
			throw new UnsupportedOperationException("Two-Stage local window not use map state!");
		}

		@Override
		public <N, V> StateListView<N, V> getStateListView(String stateName, ListViewTypeInfo<V> listViewTypeInfo) throws Exception {
			throw new UnsupportedOperationException("Two-Stage local window not use list state!");
		}

		@Override
		public RuntimeContext getRuntimeContext() {
			return ctx;
		}
	}
}
