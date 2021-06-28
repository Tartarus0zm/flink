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

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.util.BaseRowUtil;
import org.apache.flink.table.runtime.generated.GeneratedNamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.bundle.trigger.BundleTrigger;
import org.apache.flink.table.runtime.operators.bundle.trigger.BundleTriggerCallback;
import org.apache.flink.table.runtime.operators.window.assigners.CumulativeWindowAssigner;
import org.apache.flink.table.runtime.operators.window.triggers.Trigger;
import org.apache.flink.table.types.logical.LogicalType;

import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * Cumulative mini-batch window operator without allowLateness.
 *
 * @param <K>
 */
public class CumulativeMiniBatchAggregateWindowOperatorWithoutLateness<K> extends CumulativeAggregateWindowOperatorWithoutLateness<K> implements BundleTriggerCallback {

	private final int bufferPaneNum;

	/** mini-batch cache for window agg. */
	private transient Map<TimeWindow, Map<K, BaseRow>> accBuffer;
	private final long step;
	private final BundleTrigger<BaseRow> bundleTrigger;
	private transient long bufferedPaneEndTime = 0L;
	protected transient int numOfBufferedElements = 0;
	protected transient int numOfNotBufferedElements = 0;

	CumulativeMiniBatchAggregateWindowOperatorWithoutLateness(
		NamespaceAggsHandleFunction<TimeWindow> windowAggregator,
		RecordEqualiser equaliser,
		CumulativeWindowAssigner windowAssigner,
		Trigger<TimeWindow> trigger,
		TypeSerializer<TimeWindow> windowSerializer,
		LogicalType[] inputFieldTypes,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes,
		int rowtimeIndex,
		boolean sendRetraction,
		boolean enableSkipSameUBUA,
		BundleTrigger bundleTrigger,
		int bufferPaneNum) {
		super(
			windowAggregator,
			equaliser,
			windowAssigner,
			trigger,
			windowSerializer,
			inputFieldTypes,
			accumulatorTypes,
			aggResultTypes,
			windowPropertyTypes,
			rowtimeIndex,
			sendRetraction,
			enableSkipSameUBUA);
		this.bundleTrigger = bundleTrigger;
		this.bufferPaneNum = bufferPaneNum;

		this.step = windowAssigner.getStep();
	}

	CumulativeMiniBatchAggregateWindowOperatorWithoutLateness(
		GeneratedNamespaceAggsHandleFunction<TimeWindow> generatedAggWindowAggregator,
		GeneratedRecordEqualiser generatedEqualiser,
		CumulativeWindowAssigner windowAssigner,
		Trigger<TimeWindow> trigger,
		TypeSerializer<TimeWindow> windowSerializer,
		LogicalType[] inputFieldTypes,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes,
		int rowtimeIndex,
		boolean sendRetraction,
		boolean enableSkipSameUBUA,
		BundleTrigger bundleTrigger,
		int bufferPaneNum) {
		super(
			generatedAggWindowAggregator,
			generatedEqualiser,
			windowAssigner,
			trigger,
			windowSerializer,
			inputFieldTypes,
			accumulatorTypes,
			aggResultTypes,
			windowPropertyTypes,
			rowtimeIndex,
			sendRetraction,
			enableSkipSameUBUA);
		this.bundleTrigger = bundleTrigger;
		this.bufferPaneNum = bufferPaneNum;

		this.step = windowAssigner.getStep();
	}

	@Override
	public void open() throws Exception {
		super.open();

		accBuffer = new HashMap<>();
		this.bundleTrigger.registerCallback(this);
		this.bundleTrigger.reset();
		LOG.info("Cumulative Window Mini Batch BundleOperator's trigger info: " + bundleTrigger.explain());
		// counter metric to get the size of bundle
		metrics.gauge("windowBundleSize", (Gauge<Integer>) () -> numOfBufferedElements);
		metrics.gauge("windowNotBundleSize", (Gauge<Integer>) () -> numOfNotBufferedElements);
	}

	@Override
	public void close() throws Exception {
		super.close();
		accBuffer.clear();
	}

	@Override
	public void processElement(StreamRecord<BaseRow> record) throws Exception {
		BaseRow inputRow = record.getValue();
		long timestamp;
		if (cumulativeWindowAssigner.isEventTime()) {
			timestamp = inputRow.getLong(rowtimeIndex);
		} else {
			timestamp = internalTimerService.currentProcessingTime();
		}
		// the windows which the input row should be placed into
		Collection<TimeWindow> affectedWindows = windowFunction.assignStateNamespace(inputRow, timestamp);
		if (affectedWindows.size() == 1) {
			TimeWindow window = affectedWindows.iterator().next();
			if (window.getEnd() < bufferedPaneEndTime) {
				Map<K, BaseRow> keyedAccs = accBuffer.get(window);
				if (keyedAccs == null) {
					keyedAccs = new HashMap<>();
					accBuffer.put(window, keyedAccs);
				}
				BaseRow bufferedAcc = keyedAccs.get(getCurrentKey());
				if (bufferedAcc == null) {
					bufferedAcc = windowAggregator.createAccumulators();
					keyedAccs.put((K) getCurrentKey(), bufferedAcc);
				}
				windowAggregator.setAccumulators(null, bufferedAcc);
				if (BaseRowUtil.isAccumulateMsg(inputRow)) {
					windowAggregator.accumulate(inputRow);
				} else {
					windowAggregator.retract(inputRow);
				}
				keyedAccs.put((K) getCurrentKey(), windowAggregator.getAccumulators());

				// the actual window which the input row is belongs to
				Collection<TimeWindow> actualWindows = windowFunction.assignActualWindows(inputRow, timestamp);
				if (actualWindows.size() == 1) {
					TimeWindow actualWindow = actualWindows.iterator().next();
					triggerContext.setWindow(actualWindow);
					boolean triggerResult = triggerContext.onElement(inputRow, timestamp);
					if (triggerResult) {
						emitWindowResult(window);
					}
					// register a clean up timer for the window
					registerCleanupTimer(window);
				} else {
					LOG.warn("This is a bug! " +
						"{} must have a actual window for current watermark {} !!!!",
						timestamp,
						internalTimerService.currentWatermark());
				}
				numOfBufferedElements++;
				bundleTrigger.onElement(inputRow);
			} else {
				numOfNotBufferedElements++;
				super.processElement(record);
			}
		} else if (affectedWindows.isEmpty()) {
			// markEvent will increase numLateRecordsDropped
			lateRecordsDroppedRate.markEvent();
			// Record the delay time of recently dropped data
			droppedDelayTime.update(internalTimerService.currentWatermark() - timestamp);
		} else {
			throw new UnsupportedOperationException("This is a bug! In the Cumulative window scenario," +
				" data cannot belong to multiple windows! timestamp = " + timestamp + "; isEventTime = " +
				cumulativeWindowAssigner.isEventTime());
		}
	}

	public void finishBundle() throws Exception {
		Object currentKey = getCurrentKey();
		if (!accBuffer.isEmpty()) {
			numOfBufferedElements = 0;
			numOfNotBufferedElements = 0;
		}
		Iterator<Map.Entry<TimeWindow, Map<K, BaseRow>>> aggAccIterator = accBuffer.entrySet().iterator();
		while (aggAccIterator.hasNext()) {
			Map.Entry<TimeWindow, Map<K, BaseRow>> windowAccs = aggAccIterator.next();
			TimeWindow window = windowAccs.getKey();
			Iterator<Map.Entry<K, BaseRow>> keyAccIterator = windowAccs.getValue().entrySet().iterator();
			while (keyAccIterator.hasNext()) {
				Map.Entry<K, BaseRow> keyAcc = keyAccIterator.next();
				setCurrentKey(keyAcc.getKey());
				windowState.setCurrentNamespace(window);
				BaseRow windowStateAcc = windowState.value();
				if (windowStateAcc == null) {
					windowStateAcc = windowAggregator.createAccumulators();
				}
				windowAggregator.setAccumulators(window, windowStateAcc);
				windowAggregator.merge(null, keyAcc.getValue());
				windowState.update(windowAggregator.getAccumulators());
				keyAccIterator.remove();
			}
			aggAccIterator.remove();
		}

		if (currentKey != null) {
			setCurrentKey(currentKey);
		}
		bundleTrigger.reset();
	}

	@Override
	protected void emitWindowResult(TimeWindow window) throws Exception {
		finishBundle();
		super.emitWindowResult(window);
		long nextBufferedPaneEndTime = window.getEnd() + bufferPaneNum * step;
		if (nextBufferedPaneEndTime > bufferedPaneEndTime) {
			bufferedPaneEndTime = nextBufferedPaneEndTime;
		}
	}

	@Override
	public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
		finishBundle();
		super.prepareSnapshotPreBarrier(checkpointId);
	}
}
