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
import org.apache.flink.table.dataformat.util.BaseRowUtil;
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

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * Cumulative window operator with allowLateness.
 *
 * 比如 size = 1day，step = 1h
 * 该算子和 CumulativeAggregateWindowOperatorWithoutLateness 的区别如下：
 * CumulativeAggregateWindowOperatorWithoutLateness watermark 到 24:00 后，算子会立刻清理掉前一天的窗口数据，不会保留更久。
 * 而该算子会在watermark 超过 24:00 以后，状态仍会多保留 allowlateness 这么久。比如 allowlateness 是 1h，算子会在watermark 到第二天 01:00 以后再清理前一天的状态。
 *
 * 对不同迟到程度的数据，该算子的行为也不同，分别如下：
 *
 * <p/>1.当 watermark 已经到 13:05，来了一条迟到数据，其时间戳是 12:50。算子不会更新已经发出的[00:00 ~ 13:00) 窗口结果，但是在下一个窗口，即[00:00～14:00) 的结果里会算上这条数据;
 * <p/>2.当watermark 已经到了第二天的 00:50，来了一条迟到数据，其时间戳是前一天的 23:59。
 * 		2.1 如果 allowlateness 是 1h。算子会撤回已经发出的 [00:00 ~ 24:00) 窗口的结果，并发出更新后的结果。 当watermark 到第二天的01:00 时，前一天的状态会被清理。
 * 		2.2 如果 allowlateness 是 0.5h。这条迟到数据会被丢弃，因为这条数据迟到太久， window 的状态之前就已经被清理掉。
 * 最后：在上面的case 里，第1种情况的迟到数据两个算子的处理行为完全一致。第二种情况（2.1和2.2）下，两个算子的行为有差别。
 */
public class CumulativeAggregateWindowOperatorWithLateness<K> extends AggregateWindowOperator<K, TimeWindow> {

	protected final CumulativeWindowAssigner cumulativeWindowAssigner;

	CumulativeAggregateWindowOperatorWithLateness(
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
		checkArgument(sendRetraction,
			"Cumulative Window enable allowed lateness, sendRetraction must be true!");
	}

	CumulativeAggregateWindowOperatorWithLateness(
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
		checkArgument(sendRetraction,
			"Cumulative Window enable allowed lateness, sendRetraction must be true!");
	}

	@Override
	protected InternalWindowProcessFunction<K, TimeWindow> initializeWindowFunction() {
		return new CumulativeWindowProcessFunctionWithLateness<>(
			cumulativeWindowAssigner, windowAggregator, allowedLateness);
	}

	@Override
	protected void registerCleanupTimer(TimeWindow window) {
		// Does not register cleanup timer because cleanup timer is register by window complete;
		// When the window ends, it will be determined in the method cleanWindowIfNeeded whether to clean up the state:
		// If it is the end of window and not the time of cleanup timer then register cleanup timer.
	}

	@Override
	protected void emitWindowResult(TimeWindow window) throws Exception {
		windowFunction.prepareAggregateAccumulatorForEmit(window);
		BaseRow aggResult = aggWindowAggregator.getValue(window);
		if (window.equals(cumulativeWindowAssigner.getCompleteWindow(window))) {
			// only complete window need update previousState
			previousState.setCurrentNamespace(window);
			BaseRow previousAggResult = previousState.value();
			// has emitted result for the window
			if (previousAggResult != null) {
				// current agg is not equal to the previous emitted, should emit retract
				if (!enableSkipSameUBUA || !equaliser.equalsWithoutHeader(aggResult, previousAggResult)) {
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
			} else {
				// send accumulate
				reuseOutput.replace((BaseRow) getCurrentKey(), aggResult);
				BaseRowUtil.setAccumulate(reuseOutput);
				collector.collect(reuseOutput);
				// update previousState
				previousState.update(aggResult);
			}
		}
		// the first fire for the window, only send accumulate
		else {
			// send accumulate
			reuseOutput.replace((BaseRow) getCurrentKey(), aggResult);
			BaseRowUtil.setAccumulate(reuseOutput);
			collector.collect(reuseOutput);
		}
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

	private class CumulativeWindowProcessFunctionWithLateness<K> extends PanedWindowProcessFunction<K, TimeWindow> {

		private static final long serialVersionUID = 1L;

		private CumulativeWindowProcessFunctionWithLateness(
			CumulativeWindowAssigner windowAssigner,
			NamespaceAggsHandleFunctionBase<TimeWindow> windowAggregator, long allowedLateness) {
			super(windowAssigner, windowAggregator, allowedLateness);
		}

		/** checks whether the pane is late (e.g. can be / has been cleanup) */
		@Override
		protected boolean isPaneLate(TimeWindow pane) {
			// whether the pane is late if current watermark pass pane end time
			return isWindowLate(pane);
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
			// 根据时间戳算出对应的pane
			TimeWindow pane = cumulativeWindowAssigner.assignPane(inputRow, timestamp);
			if (cumulativeWindowAssigner.isEventTime()) {
				long currentWatermark = ctx.currentWatermark();
				//如果 pane end > watermark 是正常Cumulate window内的pane
				if (pane.maxTimestamp() > currentWatermark) {
					return Collections.singleton(pane);
				}
				TimeWindow cumulateWindow = cumulativeWindowAssigner.getLastWindow(pane);
				// 如果 watermark >= Cumulate window end + allowedLateness 则说明数据完全迟到了,需要丢弃
				if (currentWatermark >= cumulateWindow.maxTimestamp() + allowedLateness) {
					return Collections.emptyList();
				}
				// 如果 pane end >= watermark, 但是Cumulate window end < watermark, 是Cumulate window内延迟
				// Cumulate window 虽然结束了, 但是还在允许延迟范围内,返回 base pane
				return Collections.singleton(getMergedStateNamespace(cumulateWindow));
			} else {
				return Collections.singleton(pane);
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
			// 根据时间戳，算出对应的window
			TimeWindow firstNonLateWindow = cumulativeWindowAssigner.getFirstNotLateAssignedWindow(
				timestamp,
				ctx.currentWatermark());
			if (firstNonLateWindow != null) {
				return Collections.singleton(firstNonLateWindow);
			} else {
				//如果在allowedLateness延迟范围内,返回
				TimeWindow cumulateWindow = cumulativeWindowAssigner.getLastWindow(timestamp);
				if (cumulateWindow.maxTimestamp() + allowedLateness > ctx.currentWatermark()) {
					return Collections.singleton(cumulateWindow);
				}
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
			clearExpiredPanes(window);

			if (!reachEnd) {
				ctx.clearPreviousState(window);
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
			} else {
				// 正常触发 window 结束;
				// register allowedLateness trigger timer
				if (!isCleanupTime(window, currentTime)) {
					internalTimerService.registerEventTimeTimer(window,window.maxTimestamp() + allowedLateness);
				} else {
					TimeWindow mergedStateNamespace = getMergedStateNamespace(window);
					ctx.clearWindowState(mergedStateNamespace);
					ctx.clearPreviousState(mergedStateNamespace);
					ctx.clearPreviousState(window);
				}
			}
		}

		private void clearExpiredPanes(TimeWindow window) throws Exception {
			TimeWindow mergedStateNamespace = getMergedStateNamespace(window);
			// we save merged state in the first pane, skip cleanup for the merged state
			if (!mergedStateNamespace.equals(window)) {
				// clean up latest pane state
				TimeWindow latestPane = cumulativeWindowAssigner.getLastPane(window);
				ctx.clearWindowState(latestPane);
				ctx.clearPreviousState(latestPane);
			}
		}
	}
}
