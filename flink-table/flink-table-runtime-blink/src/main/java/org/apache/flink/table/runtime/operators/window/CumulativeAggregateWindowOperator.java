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

import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.typeutils.TupleTypeInfo;
import org.apache.flink.runtime.state.internal.InternalValueState;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.runtime.generated.GeneratedNamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunctionBase;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.window.assigners.CumulativeWindowAssigner;
import org.apache.flink.table.runtime.operators.window.internal.InternalWindowProcessFunction;
import org.apache.flink.table.runtime.operators.window.internal.PanedWindowProcessFunction;
import org.apache.flink.table.runtime.operators.window.triggers.Trigger;
import org.apache.flink.table.runtime.typeutils.BaseRowTypeInfo;
import org.apache.flink.table.types.logical.LogicalType;

/**
 * Cumulative window operator.
 * @param <K>
 */
public class CumulativeAggregateWindowOperator<K> extends AggregateWindowOperator<K, TimeWindow> {

	private final CumulativeWindowAssigner cumulativeWindowAssigner;
	private final boolean withoutLateness;
	private transient InternalValueState<K, TimeWindow, Tuple2<Long, BaseRow>> mergedPaneState;

	CumulativeAggregateWindowOperator(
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
		this.cumulativeWindowAssigner = windowAssigner;
		this.withoutLateness = allowedLateness == 0L;
	}

	CumulativeAggregateWindowOperator(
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
		this.cumulativeWindowAssigner = windowAssigner;
		this.withoutLateness = allowedLateness == 0L;
	}

	@Override
	public void open() throws Exception {
		super.open();
		if (withoutLateness) {
			StateDescriptor<ValueState<Tuple2<Long, BaseRow>>, Tuple2<Long, BaseRow>> windowStateDescriptor = new ValueStateDescriptor<>(
				"cumulative-window-merged-pane-state",
				new TupleTypeInfo<>(
					BasicTypeInfo.LONG_TYPE_INFO,
					new BaseRowTypeInfo(accumulatorTypes)));
			this.mergedPaneState = (InternalValueState<K, TimeWindow, Tuple2<Long, BaseRow>>) getOrCreateKeyedState(windowSerializer, windowStateDescriptor);
		}
	}

	@Override
	protected InternalWindowProcessFunction<K, TimeWindow> initializeWindowFunction() {
		if (withoutLateness) {
			return new CumulativeWindowProcessFunctionWithoutLateness<>(cumulativeWindowAssigner, windowAggregator);
		} else {
			return new CumulativeWindowProcessFunction<>(cumulativeWindowAssigner, windowAggregator, allowedLateness);
		}
	}

	/**
	 * If window aggregate allow lateness, we could not merge pane to a complete window state when trigger window,
	 * because each pane state maybe changed after merged if it receive late data.
	 *
	 * @param <K>
	 */
	private class CumulativeWindowProcessFunction<K> extends PanedWindowProcessFunction<K, TimeWindow> {

		private static final long serialVersionUID = 1L;

		public CumulativeWindowProcessFunction(
			CumulativeWindowAssigner windowAssigner,
			NamespaceAggsHandleFunctionBase<TimeWindow> windowAggregator,
			long allowedLateness) {
			super(windowAssigner, windowAggregator, allowedLateness);
		}

		/**
		 * checks whether the pane is late (e.g. can be / has been cleanup)
		 */
		@Override
		protected boolean isPaneLate(TimeWindow pane) {
			// whether the pane is late if current watermark pass pane end time
			return cumulativeWindowAssigner.isEventTime() && isWindowLate(pane);
		}
	}

	private class CumulativeWindowProcessFunctionWithoutLateness<K> extends PanedWindowProcessFunction<K, TimeWindow> {

		private static final long serialVersionUID = 1L;

		public CumulativeWindowProcessFunctionWithoutLateness(
			CumulativeWindowAssigner windowAssigner,
			NamespaceAggsHandleFunctionBase<TimeWindow> windowAggregator) {
			super(windowAssigner, windowAggregator, 0L);
		}

		@Override
		public void prepareAggregateAccumulatorForEmit(TimeWindow window) throws Exception {
			TimeWindow completeWindow = cumulativeWindowAssigner.getCompleteWindow(window);
			BaseRow mergedAcc = null;
			long lastMergedPaneEnd = -1;
			mergedPaneState.setCurrentNamespace(completeWindow);
			Tuple2<Long, BaseRow> mergedWindowState = mergedPaneState.value();
			if (mergedWindowState != null) {
				lastMergedPaneEnd = mergedWindowState.f0;
				mergedAcc = mergedWindowState.f1;
			}
			Iterable<TimeWindow> panes = cumulativeWindowAssigner.splitIntoPanes(window);
			BaseRow acc = windowAggregator.createAccumulators();
			// null namespace means use heap data views
			windowAggregator.setAccumulators(null, acc);
			boolean hasNewPaneStateToMerge = false;
			for (TimeWindow pane : panes) {
				// skip pane which already merged
				if (pane.getStart() < lastMergedPaneEnd) {
					continue;
				}
				BaseRow paneAcc = ctx.getWindowAccumulators(pane);
				if (paneAcc != null) {
					hasNewPaneStateToMerge = true;
					windowAggregator.merge(pane, paneAcc);
				}
			}
			if (hasNewPaneStateToMerge) {
				BaseRow newIncrAccumulator = windowAggregator.getAccumulators();
				if (mergedAcc == null) {
					mergedAcc = windowAggregator.createAccumulators();
				}
				windowAggregator.setAccumulators(completeWindow, mergedAcc);
				// merge new pane state
				windowAggregator.merge(null, newIncrAccumulator);
				// update merged state
				mergedPaneState.setCurrentNamespace(completeWindow);
				BaseRow newMergedAcc = windowAggregator.getAccumulators();
				mergedPaneState.update(Tuple2.of(window.getEnd(), newMergedAcc));
			} else {
				// get merged state directly if there are no new panes
				windowAggregator.merge(completeWindow, mergedAcc);
			}
		}

		@Override
		public void cleanWindowIfNeeded(TimeWindow window, long currentTime) throws Exception {
			if (isCleanupTime(window, currentTime)) {
				Iterable<TimeWindow> panes = cumulativeWindowAssigner.splitIntoPanes(window);
				for (TimeWindow pane : panes) {
					ctx.clearWindowState(pane);
				}
				boolean isCompleteWindow = cumulativeWindowAssigner.isCompleteWindow(window);
				// clear merged state if the current window is complete window
				if (isCompleteWindow) {
					mergedPaneState.setCurrentNamespace(window);
					mergedPaneState.clear();
				}
				ctx.clearTrigger(window);
				ctx.clearPreviousState(window);
			}
		}
	}
}
