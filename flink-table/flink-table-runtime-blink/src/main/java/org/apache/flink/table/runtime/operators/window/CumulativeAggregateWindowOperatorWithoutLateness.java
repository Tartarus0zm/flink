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

	protected final CumulativeWindowAssigner cumulativeWindowAssigner;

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
		// Does not register cleanup timer because cleanup timer is equals to window trigger timer
		// which already registered,
		// Note: the performance improvement only works for WindowOperator which does not allow
		// lateness and late-fire.
	}

	@Override
	public void onEventTime(InternalTimer<K, TimeWindow> timer) throws Exception {
		triggerWindow(timer);
	}

	@Override
	public void onProcessingTime(InternalTimer<K, TimeWindow> timer) throws Exception {
		triggerWindow(timer);
	}

	protected void triggerWindow(InternalTimer<K, TimeWindow> timer) throws Exception {
		setCurrentKey(timer.getKey());
		TimeWindow window = timer.getNamespace();
		emitWindowResult(window);
		windowFunction.cleanWindowIfNeeded(window, timer.getTimestamp());
	}

	protected boolean reachEnd(TimeWindow window) throws Exception {
		TimeWindow completeWindow = cumulativeWindowAssigner.getCompleteWindow(window);
		return window.getEnd() >= completeWindow.getEnd();
	}

	private class CumulativeWindowProcessFunctionWithoutLateness<K> extends PanedWindowProcessFunction<K, TimeWindow> {

		private static final long serialVersionUID = 1L;

		private CumulativeWindowProcessFunctionWithoutLateness(
			CumulativeWindowAssigner windowAssigner,
			NamespaceAggsHandleFunctionBase<TimeWindow> windowAggregator) {
			super(windowAssigner, windowAggregator, 0L);
		}

		/** checks whether the pane is late (e.g. can be / has been cleanup) */
		@Override
		protected boolean isPaneLate(TimeWindow pane) {
			// whether the pane is late if current watermark pass pane end time
			return isWindowLate(pane);
		}

		/**
		 * Returns {@code true} if the watermark is after the end timestamp of the given window.
		 */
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
			// Returns the first pane namespace as merged state namespace here because we merged
			// all pane state into first pane,
			return cumulativeWindowAssigner.getFirstPane(window);
		}

		/**
		 * For normal data, assigns the input element into the pane namespace which it should be
		 * accumulated/retracted into.
		 * For late data, if the last window it belongs to is not late yet, the input element
		 * should be accumulated/retracted into the merged state, which means it could still
		 * effect result of windows which have not been triggered yet. If the last window it
		 * belongs to is already late, the data should be discarded which means it could not
		 * effect any window result.
		 *
		 * @param inputRow  the input element
		 * @param timestamp the timestamp of the element or the processing time (depends on the type of
		 *                  assigner)
		 * @return the state namespace
		 */
		@Override
		public Collection<TimeWindow> assignStateNamespace(BaseRow inputRow, long timestamp) throws Exception {
			TimeWindow pane = cumulativeWindowAssigner.assignPane(inputRow, timestamp);
			if (!isWindowLate(pane)) {
				// If the input element is not late, return pane state namespace which input
				// element should be accumulated/retracted into.
				return Collections.singleton(pane);
			} else {
				TimeWindow lastWindow = cumulativeWindowAssigner.getLastWindow(pane);
				if (!isWindowLate(lastWindow)) {
					// If the last window it belongs to is not late yet, the input data should
					// be accumulated/retracted into the merged state, which means it could still
					// effect result of windows which have not been triggered yet.
					return Collections.singleton(getMergedStateNamespace(lastWindow));
				} else {
					// If the last window it belongs to is already late, the input data could not
					// effect any window result.
					return Collections.emptyList();
				}
			}
		}

		/**
		 * Assigns the input element into the actual windows which the {@link Trigger} should trigger
		 * on.
		 * Note: Returns collection only contains the first actual window. later window trigger
		 * timer would be registered after trigger previous window.
		 *
		 * @param inputRow  the input element
		 * @param timestamp the timestamp of the element or the processing time (depends on the type of
		 *                  assigner)
		 * @return the actual windows
		 */
		@Override
		public Collection<TimeWindow> assignActualWindows(BaseRow inputRow, long timestamp) throws Exception {
			TimeWindow firstNonLateWindow = cumulativeWindowAssigner.getFirstNotLateAssignedWindow(
				timestamp,
				ctx.currentWatermark());
			if (firstNonLateWindow != null) {
				return Collections.singleton(firstNonLateWindow);
			} else {
				return Collections.emptyList();
			}
		}

		@Override
		public void prepareAggregateAccumulatorForEmit(TimeWindow window) throws Exception {
			// load the merged state
			TimeWindow mergedStateNamespace = getMergedStateNamespace(window);
			BaseRow mergedState = ctx.getWindowAccumulators(mergedStateNamespace);
			if (mergedState == null) {
				mergedState = windowAggregator.createAccumulators();
			}
			// set base accumulator
			windowAggregator.setAccumulators(mergedStateNamespace, mergedState);
			// if this is the first pane, there is nothing to merge
			if (mergedStateNamespace.equals(window)) {
				return;
			}
			// merge the latest pane state into merged state
			TimeWindow toBeMergedPane = cumulativeWindowAssigner.getLastPane(window);
			BaseRow toBeMergedPaneAcc = ctx.getWindowAccumulators(toBeMergedPane);
			if (toBeMergedPaneAcc != null) {
				windowAggregator.merge(toBeMergedPane, toBeMergedPaneAcc);
				ctx.setWindowAccumulators(mergedStateNamespace, windowAggregator.getAccumulators());
			}
		}

		@Override
		public void cleanWindowIfNeeded(TimeWindow window, long currentTime) throws Exception {
			boolean reachEnd = reachEnd(window);
			clearExpiredPanes(window, reachEnd);
			ctx.clearPreviousState(window);

			if (!reachEnd) {
				// register trigger timer of next window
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
		}

		private void clearExpiredPanes(TimeWindow window, boolean reachEnd) throws Exception {
			TimeWindow mergedStateNamespace = getMergedStateNamespace(window);
			// we save merged state in the first pane, skip cleanup for the merged state
			if (!mergedStateNamespace.equals(window)) {
				// clean up latest pane state
				TimeWindow latestPane = cumulativeWindowAssigner.getLastPane(window);
				ctx.clearWindowState(latestPane);
			}

			// when this is the complete window, we need to cleanup the merged state (i.e. first pane)
			if (reachEnd) {
				ctx.clearWindowState(mergedStateNamespace);
			}
		}
	}
}
