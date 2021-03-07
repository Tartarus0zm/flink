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
import org.apache.flink.streaming.api.operators.InternalTimer;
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
import org.apache.flink.table.types.logical.LogicalType;

import java.util.Collection;
import java.util.Collections;

/**
 * Cumulative window operator without allowLateness.
 *
 * @param <K>
 */
public class CumulativeAggregateWindowOperatorWithoutLateness<K> extends AggregateWindowOperator<K, TimeWindow> {

	private final CumulativeWindowAssigner cumulativeWindowAssigner;

	CumulativeAggregateWindowOperatorWithoutLateness(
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
			0L,
			enableSkipSameUBUA);
		this.cumulativeWindowAssigner = windowAssigner;
	}

	CumulativeAggregateWindowOperatorWithoutLateness(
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
			0L,
			enableSkipSameUBUA);
		this.cumulativeWindowAssigner = windowAssigner;
	}

	@Override
	protected InternalWindowProcessFunction<K, TimeWindow> initializeWindowFunction() {
		return new CumulativeWindowProcessFunctionWithoutLateness<>(cumulativeWindowAssigner, windowAggregator);
	}

	@Override
	protected void registerCleanupTimer(TimeWindow window) {
		// skip register cleanup timer because cleanup timer is equals to window trigger timer
		// which already registered
	}

	@Override
	public void onEventTime(InternalTimer<K, TimeWindow> timer) throws Exception {
		triggerWindow(timer);
	}

	@Override
	public void onProcessingTime(InternalTimer<K, TimeWindow> timer) throws Exception {
		triggerWindow(timer);
	}

	private void triggerWindow(InternalTimer<K, TimeWindow> timer) throws Exception {
		setCurrentKey(timer.getKey());
		TimeWindow window = timer.getNamespace();
		emitWindowResult(window);
		windowFunction.cleanWindowIfNeeded(window, timer.getTimestamp());
	}

	private class CumulativeWindowProcessFunctionWithoutLateness<K> extends PanedWindowProcessFunction<K, TimeWindow> {

		private static final long serialVersionUID = 1L;

		public CumulativeWindowProcessFunctionWithoutLateness(
			CumulativeWindowAssigner windowAssigner,
			NamespaceAggsHandleFunctionBase<TimeWindow> windowAggregator) {
			super(windowAssigner, windowAggregator, 0L);
		}

		@Override
		protected boolean isPaneLate(TimeWindow pane) {
			// whether the pane is late if current watermark pass pane end time
			return isWindowLate(pane);
		}

		@Override
		protected boolean isWindowLate(TimeWindow window) {
			return (cumulativeWindowAssigner.isEventTime() && (window.maxTimestamp() <= ctx.currentWatermark()));
		}

		/**
		 * Gets namespace of merged state based on given window.
		 *
		 * @param window
		 * @return merged state namespace
		 */
		private TimeWindow getMergedStateNamespace(TimeWindow window) {
			// Merged state into first pane
			return cumulativeWindowAssigner.getFirstPane(window);
		}

		@Override
		public Collection<TimeWindow> assignStateNamespace(BaseRow inputRow, long timestamp) throws Exception {
			TimeWindow pane = cumulativeWindowAssigner.assignPane(inputRow, timestamp);
			if (!isWindowLate(pane)) {
				return Collections.singleton(pane);
			} else {
				TimeWindow lastWindow = cumulativeWindowAssigner.getLastWindow(pane);
				if (!isWindowLate(lastWindow)) {
					return Collections.singleton(getMergedStateNamespace(lastWindow));
				} else {
					return Collections.emptyList();
				}
			}
		}

		@Override
		public Collection<TimeWindow> assignActualWindows(BaseRow inputRow, long timestamp) throws Exception {
			Collection<TimeWindow> elementWindows = cumulativeWindowAssigner.assignWindows(inputRow, timestamp);
			for (TimeWindow window : elementWindows) {
				if (!isWindowLate(window)) {
					return Collections.singleton(window);
				}
			}
			return Collections.emptyList();
		}

		@Override
		public void prepareAggregateAccumulatorForEmit(TimeWindow window) throws Exception {
			// load the merged state
			TimeWindow mergedStateNamespace = getMergedStateNamespace(window);
			BaseRow sharedState = ctx.getWindowAccumulators(mergedStateNamespace);
			if (sharedState == null) {
				sharedState = windowAggregator.createAccumulators();
			}
			// set base accumulator
			windowAggregator.setAccumulators(mergedStateNamespace, sharedState);
			// if this is the first pane, there is nothing to merge
			if (mergedStateNamespace.equals(window)) {
				return;
			}
			// merge the latest pane state into first pane state
			TimeWindow toBeMergedPane = cumulativeWindowAssigner.getLastPane(window);
			BaseRow toBeMergedPaneAcc = ctx.getWindowAccumulators(toBeMergedPane);
			if (toBeMergedPaneAcc != null) {
				windowAggregator.merge(toBeMergedPane, toBeMergedPaneAcc);
				ctx.setWindowAccumulators(mergedStateNamespace, windowAggregator.getAccumulators());
			}
		}

		@Override
		public void cleanWindowIfNeeded(TimeWindow window, long currentTime) throws Exception {
			clearExpiredPanes(window);
			ctx.clearPreviousState(window);

			// register next timer
			TimeWindow nextWindow = cumulativeWindowAssigner.getNextWindow(window);
			if (nextWindow != null) {
				long nextTriggerTime = nextWindow.maxTimestamp();
				if (cumulativeWindowAssigner.isEventTime()) {
					internalTimerService.registerEventTimeTimer(nextWindow, nextTriggerTime);
				} else {
					internalTimerService.registerProcessingTimeTimer(nextWindow, nextTriggerTime);
				}
			}

		}

		private void clearExpiredPanes(TimeWindow window) throws Exception {
			TimeWindow firstPane = getMergedStateNamespace(window);
			if (firstPane.equals(window)) {
				// we share state in the first pane, skip cleanup for the first pane
				return;
			}
			// clean up latest pane state
			TimeWindow latestPane = cumulativeWindowAssigner.getLastPane(window);
			ctx.clearWindowState(latestPane);

			// when this is the complete window, we need to cleanup the shared state (i.e. first pane)
			TimeWindow completeWindow = cumulativeWindowAssigner.getCompleteWindow(window);
			if (completeWindow.equals(window)) {
				ctx.clearWindowState(firstPane);
			}
		}
	}
}
