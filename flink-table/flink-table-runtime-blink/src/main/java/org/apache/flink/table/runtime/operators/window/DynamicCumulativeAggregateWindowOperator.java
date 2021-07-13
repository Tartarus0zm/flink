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

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.streaming.api.operators.InternalTimer;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.runtime.generated.GeneratedNamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.window.assigners.DynamicCumulativeWindowAssigner;
import org.apache.flink.table.runtime.operators.window.triggers.Trigger;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.util.Preconditions;

/**
 * Dynamic cumulative window operator which window max size is dynamic.
 * Note: it does not support allow lateness and late-fire
 *
 * @param <K>
 */
public class DynamicCumulativeAggregateWindowOperator<K> extends CumulativeAggregateWindowOperatorWithoutLateness<K> {

	private final DynamicCumulativeWindowAssigner windowAssigner;

	// state to record dynamic window_end time for current key
	private transient ValueState<Long> dynamicWindowMaxTime;

	DynamicCumulativeAggregateWindowOperator(
		NamespaceAggsHandleFunction<TimeWindow> windowAggregator,
		RecordEqualiser equaliser,
		DynamicCumulativeWindowAssigner windowAssigner,
		Trigger<TimeWindow> trigger,
		TypeSerializer<TimeWindow> windowSerializer,
		LogicalType[] inputFieldTypes,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes,
		int rowtimeIndex,
		boolean sendRetraction,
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
			enableSkipSameUBUA);
		// Dynamic cumulative window should be assigned to super class CumulativeAggregateWindowOperatorWithoutLateness
		// in order to avoid interact with state
		Preconditions.checkArgument(windowAssigner.getIdleTime() != Long.MAX_VALUE);
		this.windowAssigner = windowAssigner;
	}

	DynamicCumulativeAggregateWindowOperator(
		GeneratedNamespaceAggsHandleFunction<TimeWindow> generatedAggWindowAggregator,
		GeneratedRecordEqualiser generatedEqualiser,
		DynamicCumulativeWindowAssigner windowAssigner,
		Trigger<TimeWindow> trigger,
		TypeSerializer<TimeWindow> windowSerializer,
		LogicalType[] inputFieldTypes,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes,
		int rowtimeIndex,
		boolean sendRetraction,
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
			enableSkipSameUBUA);
		this.windowAssigner = windowAssigner;
	}

	@Override
	public void open() throws Exception {
		super.open();
		// Initialize the window_end time states.
		ValueStateDescriptor<Long> dynamicWindowEndTimeStateDesc = new ValueStateDescriptor<>(
			"DynamicWindowEndTimeState",
			Long.class);
		dynamicWindowMaxTime = getRuntimeContext().getState(dynamicWindowEndTimeStateDesc);
	}

	@Override
	public void processElement(StreamRecord<BaseRow> record) throws Exception {
		super.processElement(record);
		// update dynamic window_end state
		if (windowAssigner.isEventTime()) {
			long timestamp = record.getValue().getLong(rowtimeIndex);
			long dynamicWindowMaxTime = timestamp + windowAssigner.getIdleTime();
			Long curWindowMaxTime = this.dynamicWindowMaxTime.value();
			if (curWindowMaxTime == null || curWindowMaxTime < dynamicWindowMaxTime) {
				this.dynamicWindowMaxTime.update(dynamicWindowMaxTime);
			}
		} else {
			long timestamp = internalTimerService.currentProcessingTime();
			long dynamicWindowMaxTime = timestamp + windowAssigner.getIdleTime();
			this.dynamicWindowMaxTime.update(dynamicWindowMaxTime);
		}
	}

	@Override
	protected void triggerWindow(InternalTimer<K, TimeWindow> timer) throws Exception {
		setCurrentKey(timer.getKey());
		TimeWindow window = timer.getNamespace();
		Long curWindowMaxTime = dynamicWindowMaxTime.value();
		if (curWindowMaxTime != null && window.maxTimestamp() <= curWindowMaxTime) {
			emitWindowResult(window);
		}
		windowFunction.cleanWindowIfNeeded(window, timer.getTimestamp());
		// clear dynamic window-end state
		if (curWindowMaxTime != null && window.maxTimestamp() >= curWindowMaxTime) {
			dynamicWindowMaxTime.clear();
		}
	}

	@Override
	protected boolean reachEnd(TimeWindow window) throws Exception {
		Long curWindowMaxTime = dynamicWindowMaxTime.value();
		if (curWindowMaxTime == null) {
			return false;
		} else {
			return window.maxTimestamp() >= curWindowMaxTime;
		}
	}
}
