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

import org.apache.commons.lang3.ArrayUtils;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.streaming.api.operators.InternalTimer;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.GenericRow;
import org.apache.flink.table.dataformat.JoinedRow;
import org.apache.flink.table.dataformat.util.BaseRowUtil;
import org.apache.flink.table.runtime.generated.GeneratedNamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.window.assigners.WindowAssigner;
import org.apache.flink.table.runtime.operators.window.triggers.Trigger;
import org.apache.flink.table.runtime.typeutils.BaseRowSerializer;
import org.apache.flink.table.types.logical.LogicalType;

import java.util.Collection;

/**
 * A {@link HopEmitAggregateWindowOperator} for grouped window aggregates.
 * 物料流场景定制,主要扩展2个特性:
 * 	数据退场: window结束后等一个window size的时间,如果没有数据来,就触发输出一个空的消息;
 * 	数据消除: 业务其实不关心window的时间,下游需要更新db所以如果数据值一样的数据需要被过滤掉,减少下游db的压力;
 * 业务场景不需要处理延迟数据,所以暂不支持allow lateness.
 */
public class HopEmitAggregateWindowOperator<K> extends AggregateWindowOperator<K, TimeWindow> {

	private static final long serialVersionUID = 1L;

	private transient JoinedRow tmpReuseOutput;
	private transient ValueState<Long> latestPaneInputTime;
	private transient ValueState<BaseRow> previousEmitWindowState;

	private transient LogicalType[] valueTypes;

	HopEmitAggregateWindowOperator(
			NamespaceAggsHandleFunction<TimeWindow> windowAggregator,
			RecordEqualiser equaliser,
			WindowAssigner<TimeWindow> windowAssigner,
			Trigger<TimeWindow> trigger,
			TypeSerializer<TimeWindow> windowSerializer,
			LogicalType[] inputFieldTypes,
			LogicalType[] accumulatorTypes,
			LogicalType[] aggResultTypes,
			LogicalType[] windowPropertyTypes,
			int rowtimeIndex,
			boolean sendRetraction,
			long allowedLateness,
			boolean enableSkipSameUBUA) {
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
			allowedLateness,
			enableSkipSameUBUA);
		if (sendRetraction) {
			throw new UnsupportedOperationException("HOP EMIT window not support allow lateness!");
		}
	}

	HopEmitAggregateWindowOperator(
			GeneratedNamespaceAggsHandleFunction<TimeWindow> generatedAggWindowAggregator,
			GeneratedRecordEqualiser generatedEqualiser,
			WindowAssigner<TimeWindow> windowAssigner,
			Trigger<TimeWindow> trigger,
			TypeSerializer<TimeWindow> windowSerializer,
			LogicalType[] inputFieldTypes,
			LogicalType[] accumulatorTypes,
			LogicalType[] aggResultTypes,
			LogicalType[] windowPropertyTypes,
			int rowtimeIndex,
			boolean sendRetraction,
			long allowedLateness,
			boolean enableSkipSameUBUA) {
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
			allowedLateness,
			enableSkipSameUBUA);
		if (sendRetraction) {
			throw new UnsupportedOperationException("HOP EMIT window not support allow lateness!");
		}
	}

	@Override
	public void open() throws Exception {
		super.open();
		tmpReuseOutput = new JoinedRow();
	}

	@Override
	public void initializeState(StateInitializationContext context) throws Exception {
		super.initializeState(context);
		// not need window namespace
		ValueStateDescriptor<Long> latestPaneInputTimeStateDesc =
			new ValueStateDescriptor<>("latest_pane_input_time", LongSerializer.INSTANCE);
		this.latestPaneInputTime = context.getKeyedStateStore().getState(latestPaneInputTimeStateDesc);

		valueTypes = ArrayUtils.addAll(aggResultTypes, windowPropertyTypes);
		ValueStateDescriptor<BaseRow> previousEmitStateDescriptor =
			new ValueStateDescriptor<>("previous-emit-window-aggs", new BaseRowSerializer(getExecutionConfig(), valueTypes));
		this.previousEmitWindowState = context.getKeyedStateStore().getState(previousEmitStateDescriptor);
	}

	@Override
	public void processElement(StreamRecord<BaseRow> record) throws Exception {
		BaseRow inputRow = record.getValue();
		long timestamp;
		if (windowAssigner.isEventTime()) {
			timestamp = inputRow.getLong(rowtimeIndex);
		} else {
			timestamp = internalTimerService.currentProcessingTime();
		}

		// the windows which the input row should be placed into
		Collection<TimeWindow> affectedWindows = windowFunction.assignStateNamespace(inputRow, timestamp);
		boolean isElementDropped = true;
		for (TimeWindow window : affectedWindows) {
			isElementDropped = false;

			windowState.setCurrentNamespace(window);
			BaseRow acc = windowState.value();
			if (acc == null) {
				acc = windowAggregator.createAccumulators();
			}
			windowAggregator.setAccumulators(window, acc);

			if (BaseRowUtil.isAccumulateMsg(inputRow)) {
				windowAggregator.accumulate(inputRow);
			} else {
				windowAggregator.retract(inputRow);
			}
			acc = windowAggregator.getAccumulators();
			windowState.update(acc);

			//record data time
			long recordTime = window.maxTimestamp();
			Long dataTime = latestPaneInputTime.value();
			if (dataTime == null) {
				latestPaneInputTime.update(recordTime);
			} else {
				if (recordTime > dataTime) {
					latestPaneInputTime.update(recordTime);
				}
			}

			registerEmitEmptyMsgTimer(window, windowAssigner.getSize());
		}

		// the actual window which the input row is belongs to
		Collection<TimeWindow> actualWindows = windowFunction.assignActualWindows(inputRow, timestamp);
		for (TimeWindow window : actualWindows) {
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
			droppedDelayTime.update(getCurrentWatermark() - timestamp);
		}
	}

	@Override
	protected void emitWindowResult(TimeWindow window) throws Exception {
		windowFunction.prepareAggregateAccumulatorForEmit(window);
		BaseRow aggResult = aggWindowAggregator.getValue(window);

		if (sendRetraction) {
			throw new UnsupportedOperationException("HOP EMIT window not support allow lateness!");
		} else {
			BaseRow previousValue = previousEmitWindowState.value();
			if (previousValue != null) {
				if (aggResult.hasEqualsFirstNElements(previousValue, aggResultTypes, aggResultTypes.length)) {
					LOG.debug("skip same value");
					return;
				}
			}
			reuseOutput.replace((BaseRow) getCurrentKey(), aggResult);
			// no need to set header
			collector.collect(reuseOutput);
			previousEmitWindowState.update(aggResult);
		}
	}

	@Override
	public void onEventTime(InternalTimer<K, TimeWindow> timer) throws Exception {
		super.onEventTime(timer);

		if (windowAssigner.isEventTime()) {
			sendEmptyDataIfNeeded(timer);
		}
	}

	@Override
	public void onProcessingTime(InternalTimer<K, TimeWindow> timer) throws Exception {
		super.onProcessingTime(timer);

		if (!windowAssigner.isEventTime()) {
			sendEmptyDataIfNeeded(timer);
		}
	}

	private void sendEmptyDataIfNeeded(InternalTimer<K, TimeWindow> timer) throws Exception {
		if (timer.getTimestamp() - timer.getNamespace().maxTimestamp() - allowedLateness == windowAssigner.getSize()) {
			Long dataTime = latestPaneInputTime.value();
			if (dataTime != null && timer.getTimestamp() - dataTime - allowedLateness >= windowAssigner.getSize()) {
				long windowEnd = timer.getTimestamp() + 1;
				TimeWindow w = TimeWindow.of(windowEnd - windowAssigner.getSize(), windowEnd);
				windowAggregator.setAccumulators(null, windowAggregator.createAccumulators());
				collect((BaseRow) getCurrentKey(),
					((NamespaceAggsHandleFunction) windowAggregator).getValue(w));
				previousEmitWindowState.clear();
			}
		}
	}

	private void collect(BaseRow key, BaseRow aggResult) {
		tmpReuseOutput.replace(key, aggResult);
		BaseRowUtil.setAccumulate(tmpReuseOutput);
		collector.collect(tmpReuseOutput);
	}

	protected void registerEmitEmptyMsgTimer(TimeWindow paneWindow, long windowSize) {
		long emitTime = windowSize + paneWindow.maxTimestamp() + allowedLateness;
		if (emitTime == Long.MAX_VALUE) {
			// don't set a GC timer for "end of time"
			return;
		}
		triggerContext.window = paneWindow;
		if (windowAssigner.isEventTime()) {
			triggerContext.registerEventTimeTimer(emitTime);
		} else {
			triggerContext.registerProcessingTimeTimer(emitTime);
		}
		triggerContext.window = null;
	}
}
