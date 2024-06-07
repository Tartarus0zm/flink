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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.table.runtime.generated.GeneratedNamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedNamespaceTableAggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunctionBase;
import org.apache.flink.table.runtime.generated.NamespaceTableAggsHandleFunction;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.bundle.trigger.BundleTrigger;
import org.apache.flink.table.runtime.operators.window.assigners.CountSlidingWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.CountTumblingWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.CumulativeWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.DynamicCumulativeWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.InternalTimeWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.SessionWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.SlidingWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.TumblingWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.WindowAssigner;
import org.apache.flink.table.runtime.operators.window.triggers.ElementTriggers;
import org.apache.flink.table.runtime.operators.window.triggers.EventTimeTriggers;
import org.apache.flink.table.runtime.operators.window.triggers.ProcessingTimeTriggers;
import org.apache.flink.table.runtime.operators.window.triggers.Trigger;
import org.apache.flink.table.types.logical.LogicalType;

import java.time.Duration;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * The {@link WindowOperatorBuilder} is used to build {@link WindowOperator} fluently.
 *
 * <p>Note: You have to call the aggregate method before the last build method.
 *
 * <pre>
 * WindowOperatorBuilder
 *   .builder(KeyedStream)
 *   .tumble(Duration.ofMinutes(1))	// sliding(...), session(...)
 *   .withEventTime()	// withProcessingTime()
 *   .withAllowedLateness(Duration.ZERO)
 *   .withSendRetraction()
 *   .aggregate(AggregationsFunction, accTypes, windowTypes)
 *   .build();
 * </pre>
 */
public class WindowOperatorBuilder {
	protected LogicalType[] inputFieldTypes;
	protected WindowAssigner<?> windowAssigner;
	protected Trigger<?> trigger;
	protected LogicalType[] accumulatorTypes;
	protected LogicalType[] aggResultTypes;
	protected LogicalType[] windowPropertyTypes;
	protected long allowedLateness = 0L;
	protected boolean sendRetraction = false;
	protected int rowtimeIndex = -1;
	protected boolean enableSkipSameUBUA = true;
	protected BundleTrigger countBundleTrigger;
	protected int bufferPaneNum;
	protected boolean emitHopWindow = false;

	public static WindowOperatorBuilder builder() {
		return new WindowOperatorBuilder();
	}

	public WindowOperatorBuilder withInputFields(LogicalType[] inputFieldTypes) {
		this.inputFieldTypes = inputFieldTypes;
		return this;
	}

	public WindowOperatorBuilder tumble(Duration size) {
		checkArgument(windowAssigner == null);
		this.windowAssigner = TumblingWindowAssigner.of(size);
		return this;
	}

	public WindowOperatorBuilder tumble(Duration size, Duration offset) {
		checkArgument(windowAssigner == null);
		TumblingWindowAssigner windowAssigner = TumblingWindowAssigner.of(size);
		this.windowAssigner = windowAssigner.withOffset(offset);
		return this;
	}

	public WindowOperatorBuilder sliding(Duration size, Duration slide) {
		checkArgument(windowAssigner == null);
		this.windowAssigner = SlidingWindowAssigner.of(size, slide);
		return this;
	}

	public WindowOperatorBuilder sliding(Duration size, Duration slide, Duration offset) {
		checkArgument(windowAssigner == null);
		SlidingWindowAssigner windowAssigner = SlidingWindowAssigner.of(size, slide);
		this.windowAssigner = windowAssigner.withOffset(offset);
		return this;
	}

	public WindowOperatorBuilder cumulative(Duration size, Duration step, Duration offset) {
		checkArgument(windowAssigner == null);
		this.windowAssigner = CumulativeWindowAssigner.of(size, step).withOffset(offset);
		return this;
	}

	public WindowOperatorBuilder dynamicCumulative(Duration step, Duration offset) {
		checkArgument(windowAssigner == null);
		this.windowAssigner = DynamicCumulativeWindowAssigner.of(step).withOffset(offset);
		return this;
	}

	public WindowOperatorBuilder dynamicCumulative(Duration idle, Duration step, Duration offset) {
		checkArgument(windowAssigner == null);
		this.windowAssigner = DynamicCumulativeWindowAssigner.of(idle, step).withOffset(offset);
		return this;
	}

	public WindowOperatorBuilder session(Duration sessionGap) {
		checkArgument(windowAssigner == null);
		this.windowAssigner = SessionWindowAssigner.withGap(sessionGap);
		return this;
	}

	public WindowOperatorBuilder countWindow(long size) {
		checkArgument(windowAssigner == null);
		checkArgument(trigger == null);
		this.windowAssigner = CountTumblingWindowAssigner.of(size);
		this.trigger = ElementTriggers.count(size);
		return this;
	}

	public WindowOperatorBuilder countWindow(long size, long slide) {
		checkArgument(windowAssigner == null);
		checkArgument(trigger == null);
		this.windowAssigner = CountSlidingWindowAssigner.of(size, slide);
		this.trigger = ElementTriggers.count(size);
		return this;
	}

	public WindowOperatorBuilder assigner(WindowAssigner<?> windowAssigner) {
		checkArgument(this.windowAssigner == null);
		checkNotNull(windowAssigner);
		this.windowAssigner = windowAssigner;
		return this;
	}

	public WindowOperatorBuilder triggering(Trigger<?> trigger) {
		checkNotNull(trigger);
		this.trigger = trigger;
		return this;
	}

	public WindowOperatorBuilder withEventTime(int rowtimeIndex) {
		checkNotNull(windowAssigner);
		checkArgument(windowAssigner instanceof InternalTimeWindowAssigner);
		InternalTimeWindowAssigner timeWindowAssigner = (InternalTimeWindowAssigner) windowAssigner;
		this.windowAssigner = (WindowAssigner<?>) timeWindowAssigner.withEventTime();
		this.rowtimeIndex = rowtimeIndex;
		if (trigger == null) {
			this.trigger = EventTimeTriggers.afterEndOfWindow();
		}
		return this;
	}

	public WindowOperatorBuilder withProcessingTime() {
		checkNotNull(windowAssigner);
		checkArgument(windowAssigner instanceof InternalTimeWindowAssigner);
		InternalTimeWindowAssigner timeWindowAssigner = (InternalTimeWindowAssigner) windowAssigner;
		this.windowAssigner = (WindowAssigner<?>) timeWindowAssigner.withProcessingTime();
		if (trigger == null) {
			this.trigger = ProcessingTimeTriggers.afterEndOfWindow();
		}
		return this;
	}

	public WindowOperatorBuilder withAllowedLateness(Duration allowedLateness) {
		checkArgument(!allowedLateness.isNegative());
		if (allowedLateness.toMillis() > 0) {
			this.allowedLateness = allowedLateness.toMillis();
			// allow late element, which means this window will send retractions
			this.sendRetraction = true;
		}
		return this;
	}

	public WindowOperatorBuilder withSendRetraction() {
		this.sendRetraction = true;
		return this;
	}

	public WindowOperatorBuilder disableSkipSameUBUA() {
		this.enableSkipSameUBUA = false;
		return this;
	}

	public WindowOperatorBuilder enableSkipSameUBUA() {
		this.enableSkipSameUBUA = true;
		return this;
	}

	public WindowOperatorBuilder withMiniBatchBundleTrigger(BundleTrigger countBundleTrigger) {
		this.countBundleTrigger = countBundleTrigger;
		return this;
	}

	public WindowOperatorBuilder withBufferPaneNum(int bufferPaneNum) {
		this.bufferPaneNum = bufferPaneNum;
		return this;
	}

	public WindowOperatorBuilder enableEmitHopWindow() {
		this.emitHopWindow = true;
		return this;
	}

	public WindowOperatorBuilder disableEmitHopWindow() {
		this.emitHopWindow = false;
		return this;
	}

	protected void aggregate(
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes) {
		this.accumulatorTypes = accumulatorTypes;
		this.aggResultTypes = aggResultTypes;
		this.windowPropertyTypes = windowPropertyTypes;
	}

	public AggregateWindowOperatorBuilder aggregate(
		NamespaceAggsHandleFunction<?> aggregateFunction,
		RecordEqualiser equaliser,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes) {

		aggregate(accumulatorTypes, aggResultTypes, windowPropertyTypes);
		return new AggregateWindowOperatorBuilder(aggregateFunction, equaliser, this, enableSkipSameUBUA);
	}

	public AggregateWindowOperatorBuilder aggregate(
		GeneratedNamespaceAggsHandleFunction<?> generatedAggregateFunction,
		GeneratedRecordEqualiser generatedEqualiser,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes) {

		aggregate(accumulatorTypes, aggResultTypes, windowPropertyTypes);
		return new AggregateWindowOperatorBuilder(generatedAggregateFunction, generatedEqualiser, this, enableSkipSameUBUA);
	}

	public TableAggregateWindowOperatorBuilder aggregate(
		NamespaceTableAggsHandleFunction<?> tableAggregateFunction,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes) {

		aggregate(accumulatorTypes, aggResultTypes, windowPropertyTypes);
		return new TableAggregateWindowOperatorBuilder(tableAggregateFunction, this);
	}

	public TableAggregateWindowOperatorBuilder aggregate(
		GeneratedNamespaceTableAggsHandleFunction<?> generatedTableAggregateFunction,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes) {

		aggregate(accumulatorTypes, aggResultTypes, windowPropertyTypes);
		return new TableAggregateWindowOperatorBuilder(generatedTableAggregateFunction, this);
	}

	public WindowOperator aggregateAndBuild(
		GeneratedNamespaceAggsHandleFunction<?> localGeneratedAggregateFunction,
		GeneratedNamespaceAggsHandleFunction<?> globalGeneratedAggregateFunction,
		GeneratedRecordEqualiser generatedEqualiser,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes) {

		aggregate(accumulatorTypes, aggResultTypes, windowPropertyTypes);

		if (localGeneratedAggregateFunction != null) {
			return new AggregateWindowMiniBatchAccOperator(
				localGeneratedAggregateFunction,
				globalGeneratedAggregateFunction,
				generatedEqualiser,
				windowAssigner,
				trigger,
				windowAssigner.getWindowSerializer(new ExecutionConfig()),
				inputFieldTypes,
				accumulatorTypes,
				aggResultTypes,
				windowPropertyTypes,
				rowtimeIndex,
				sendRetraction,
				allowedLateness,
				enableSkipSameUBUA,
				countBundleTrigger);
		} else {
			return new AggregateWindowMiniBatchDataOperator(
				globalGeneratedAggregateFunction,
				generatedEqualiser,
				windowAssigner,
				trigger,
				windowAssigner.getWindowSerializer(new ExecutionConfig()),
				inputFieldTypes,
				accumulatorTypes,
				aggResultTypes,
				windowPropertyTypes,
				rowtimeIndex,
				sendRetraction,
				allowedLateness,
				enableSkipSameUBUA,
				countBundleTrigger);
		}
	}

	@VisibleForTesting
	WindowOperator aggregateAndBuild(
		NamespaceAggsHandleFunctionBase<?> aggregateFunction,
		RecordEqualiser equaliser,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes) {
		aggregate(accumulatorTypes, aggResultTypes, windowPropertyTypes);
		if (aggregateFunction instanceof NamespaceAggsHandleFunction) {
			return new AggregateWindowOperatorBuilder(
				(NamespaceAggsHandleFunction) aggregateFunction, equaliser, this, enableSkipSameUBUA).build();
		} else {
			return new TableAggregateWindowOperatorBuilder(
				(NamespaceTableAggsHandleFunction) aggregateFunction, this).build();
		}
	}

	/**
	 * The builder which is used to build {@link TableAggregateWindowOperator} fluently.
	 */
	public static class TableAggregateWindowOperatorBuilder {
		private NamespaceTableAggsHandleFunction<?> tableAggregateFunction;
		private GeneratedNamespaceTableAggsHandleFunction<?> generatedTableAggregateFunction;
		private WindowOperatorBuilder windowOperatorBuilder;

		public TableAggregateWindowOperatorBuilder(
			NamespaceTableAggsHandleFunction<?> tableAggregateFunction,
			WindowOperatorBuilder windowOperatorBuilder) {
			this.tableAggregateFunction = tableAggregateFunction;
			this.windowOperatorBuilder = windowOperatorBuilder;
		}

		public TableAggregateWindowOperatorBuilder(
			GeneratedNamespaceTableAggsHandleFunction<?> generatedTableAggregateFunction,
			WindowOperatorBuilder windowOperatorBuilder) {
			this.generatedTableAggregateFunction = generatedTableAggregateFunction;
			this.windowOperatorBuilder = windowOperatorBuilder;
		}

		public WindowOperator build() {
			checkNotNull(windowOperatorBuilder.trigger, "trigger is not set");
			if (windowOperatorBuilder.windowAssigner instanceof DynamicCumulativeWindowAssigner) {
				throw new UnsupportedOperationException("Dynamic cumulating window are currently not supported on TableAggregate Window.");
			}
			if (generatedTableAggregateFunction != null) {
				//noinspection unchecked
				return new TableAggregateWindowOperator(
					generatedTableAggregateFunction,
					windowOperatorBuilder.windowAssigner,
					windowOperatorBuilder.trigger,
					windowOperatorBuilder.windowAssigner.getWindowSerializer(new ExecutionConfig()),
					windowOperatorBuilder.inputFieldTypes,
					windowOperatorBuilder.accumulatorTypes,
					windowOperatorBuilder.aggResultTypes,
					windowOperatorBuilder.windowPropertyTypes,
					windowOperatorBuilder.rowtimeIndex,
					windowOperatorBuilder.sendRetraction,
					windowOperatorBuilder.allowedLateness);
			} else {
				//noinspection unchecked
				return new TableAggregateWindowOperator(
					tableAggregateFunction,
					windowOperatorBuilder.windowAssigner,
					windowOperatorBuilder.trigger,
					windowOperatorBuilder.windowAssigner.getWindowSerializer(new ExecutionConfig()),
					windowOperatorBuilder.inputFieldTypes,
					windowOperatorBuilder.accumulatorTypes,
					windowOperatorBuilder.aggResultTypes,
					windowOperatorBuilder.windowPropertyTypes,
					windowOperatorBuilder.rowtimeIndex,
					windowOperatorBuilder.sendRetraction,
					windowOperatorBuilder.allowedLateness);
			}
		}
	}

	/**
	 * The builder which is used to build {@link AggregateWindowOperator} fluently.
	 */
	public static class AggregateWindowOperatorBuilder {
		private NamespaceAggsHandleFunction<?> aggregateFunction;
		private GeneratedNamespaceAggsHandleFunction<?> generatedAggregateFunction;
		private RecordEqualiser equaliser;
		private GeneratedRecordEqualiser generatedEqualiser;
		private boolean enableSkipSameUBUA;
		private WindowOperatorBuilder windowOperatorBuilder;

		public AggregateWindowOperatorBuilder(
			GeneratedNamespaceAggsHandleFunction<?> generatedAggregateFunction,
			GeneratedRecordEqualiser generatedEqualiser,
			WindowOperatorBuilder windowOperatorBuilder,
			boolean enableSkipSameUBUA) {
			this.generatedAggregateFunction = generatedAggregateFunction;
			this.generatedEqualiser = generatedEqualiser;
			this.windowOperatorBuilder = windowOperatorBuilder;
			this.enableSkipSameUBUA = enableSkipSameUBUA;
		}

		public AggregateWindowOperatorBuilder(
			NamespaceAggsHandleFunction<?> aggregateFunction,
			RecordEqualiser equaliser,
			WindowOperatorBuilder windowOperatorBuilder,
			boolean enableSkipSameUBUA) {
			this.aggregateFunction = aggregateFunction;
			this.equaliser = equaliser;
			this.windowOperatorBuilder = windowOperatorBuilder;
			this.enableSkipSameUBUA = enableSkipSameUBUA;
		}

		public AggregateWindowOperator build() {
			checkNotNull(windowOperatorBuilder.trigger, "trigger is not set");
			WindowAssigner windowAssigner = windowOperatorBuilder.windowAssigner;
			if (windowAssigner instanceof DynamicCumulativeWindowAssigner
				&& windowOperatorBuilder.allowedLateness > 0L) {
				throw new UnsupportedOperationException(
					"Dynamic cumulative window currently does not support allow lateness.");
			}
			if (generatedAggregateFunction != null && generatedEqualiser != null) {
				if (isDynamicCumulativeWindowAssignerWithIdle(windowAssigner)) {
					return new DynamicCumulativeAggregateWindowOperator(
						generatedAggregateFunction,
						generatedEqualiser,
						(DynamicCumulativeWindowAssigner) windowAssigner,
						windowOperatorBuilder.trigger,
						windowAssigner.getWindowSerializer(new ExecutionConfig()),
						windowOperatorBuilder.inputFieldTypes,
						windowOperatorBuilder.accumulatorTypes,
						windowOperatorBuilder.aggResultTypes,
						windowOperatorBuilder.windowPropertyTypes,
						windowOperatorBuilder.rowtimeIndex,
						windowOperatorBuilder.sendRetraction,
						enableSkipSameUBUA);
				} else if (isCumulativeWindowWithoutAllowLateness(windowAssigner)) {
					if (windowOperatorBuilder.countBundleTrigger != null) {
						return new CumulativeMiniBatchAggregateWindowOperatorWithoutLateness(
							generatedAggregateFunction,
							generatedEqualiser,
							(CumulativeWindowAssigner) windowAssigner,
							windowOperatorBuilder.trigger,
							windowAssigner.getWindowSerializer(new ExecutionConfig()),
							windowOperatorBuilder.inputFieldTypes,
							windowOperatorBuilder.accumulatorTypes,
							windowOperatorBuilder.aggResultTypes,
							windowOperatorBuilder.windowPropertyTypes,
							windowOperatorBuilder.rowtimeIndex,
							windowOperatorBuilder.sendRetraction,
							enableSkipSameUBUA,
							windowOperatorBuilder.countBundleTrigger,
							windowOperatorBuilder.bufferPaneNum);
					} else {
						return new CumulativeAggregateWindowOperatorWithoutLateness(
							generatedAggregateFunction,
							generatedEqualiser,
							(CumulativeWindowAssigner) windowAssigner,
							windowOperatorBuilder.trigger,
							windowAssigner.getWindowSerializer(new ExecutionConfig()),
							windowOperatorBuilder.inputFieldTypes,
							windowOperatorBuilder.accumulatorTypes,
							windowOperatorBuilder.aggResultTypes,
							windowOperatorBuilder.windowPropertyTypes,
							windowOperatorBuilder.rowtimeIndex,
							windowOperatorBuilder.sendRetraction,
							enableSkipSameUBUA);
					}
				} else if (isCumulativeWindowWithAllowLateness(windowAssigner)) {
					return new CumulativeAggregateWindowOperatorWithLateness(
						generatedAggregateFunction,
						generatedEqualiser,
						(CumulativeWindowAssigner) windowAssigner,
						windowOperatorBuilder.trigger,
						windowAssigner.getWindowSerializer(new ExecutionConfig()),
						windowOperatorBuilder.inputFieldTypes,
						windowOperatorBuilder.accumulatorTypes,
						windowOperatorBuilder.aggResultTypes,
						windowOperatorBuilder.windowPropertyTypes,
						windowOperatorBuilder.rowtimeIndex,
						windowOperatorBuilder.sendRetraction,
						windowOperatorBuilder.allowedLateness,
						enableSkipSameUBUA
					);
				} else if (windowOperatorBuilder.emitHopWindow) {
					return new HopEmitAggregateWindowOperator(generatedAggregateFunction,
						generatedEqualiser,
						windowAssigner,
						windowOperatorBuilder.trigger,
						windowAssigner.getWindowSerializer(new ExecutionConfig()),
						windowOperatorBuilder.inputFieldTypes,
						windowOperatorBuilder.accumulatorTypes,
						windowOperatorBuilder.aggResultTypes,
						windowOperatorBuilder.windowPropertyTypes,
						windowOperatorBuilder.rowtimeIndex,
						windowOperatorBuilder.sendRetraction,
						windowOperatorBuilder.allowedLateness,
						enableSkipSameUBUA);
				} else  {
					//noinspection unchecked
					return new AggregateWindowOperator(
						generatedAggregateFunction,
						generatedEqualiser,
						windowAssigner,
						windowOperatorBuilder.trigger,
						windowAssigner.getWindowSerializer(new ExecutionConfig()),
						windowOperatorBuilder.inputFieldTypes,
						windowOperatorBuilder.accumulatorTypes,
						windowOperatorBuilder.aggResultTypes,
						windowOperatorBuilder.windowPropertyTypes,
						windowOperatorBuilder.rowtimeIndex,
						windowOperatorBuilder.sendRetraction,
						windowOperatorBuilder.allowedLateness,
						enableSkipSameUBUA);
				}
			} else {
				//noinspection unchecked
				if (isDynamicCumulativeWindowAssignerWithIdle(windowAssigner)) {
					return new DynamicCumulativeAggregateWindowOperator(
						aggregateFunction,
						equaliser,
						(DynamicCumulativeWindowAssigner) windowAssigner,
						windowOperatorBuilder.trigger,
						windowAssigner.getWindowSerializer(new ExecutionConfig()),
						windowOperatorBuilder.inputFieldTypes,
						windowOperatorBuilder.accumulatorTypes,
						windowOperatorBuilder.aggResultTypes,
						windowOperatorBuilder.windowPropertyTypes,
						windowOperatorBuilder.rowtimeIndex,
						windowOperatorBuilder.sendRetraction,
						enableSkipSameUBUA);
				} else if (isCumulativeWindowWithoutAllowLateness(windowAssigner)) {
					if (windowOperatorBuilder.countBundleTrigger != null) {
						return new CumulativeMiniBatchAggregateWindowOperatorWithoutLateness(
							aggregateFunction,
							equaliser,
							(CumulativeWindowAssigner) windowAssigner,
							windowOperatorBuilder.trigger,
							windowAssigner.getWindowSerializer(new ExecutionConfig()),
							windowOperatorBuilder.inputFieldTypes,
							windowOperatorBuilder.accumulatorTypes,
							windowOperatorBuilder.aggResultTypes,
							windowOperatorBuilder.windowPropertyTypes,
							windowOperatorBuilder.rowtimeIndex,
							windowOperatorBuilder.sendRetraction,
							enableSkipSameUBUA,
							windowOperatorBuilder.countBundleTrigger,
							windowOperatorBuilder.bufferPaneNum);
					} else {
						return new CumulativeAggregateWindowOperatorWithoutLateness(
							aggregateFunction,
							equaliser,
							(CumulativeWindowAssigner) windowAssigner,
							windowOperatorBuilder.trigger,
							windowAssigner.getWindowSerializer(new ExecutionConfig()),
							windowOperatorBuilder.inputFieldTypes,
							windowOperatorBuilder.accumulatorTypes,
							windowOperatorBuilder.aggResultTypes,
							windowOperatorBuilder.windowPropertyTypes,
							windowOperatorBuilder.rowtimeIndex,
							windowOperatorBuilder.sendRetraction,
							enableSkipSameUBUA);
					}
				} else if (isCumulativeWindowWithAllowLateness(windowAssigner)) {
					return new CumulativeAggregateWindowOperatorWithLateness(
						aggregateFunction,
						equaliser,
						(CumulativeWindowAssigner) windowAssigner,
						windowOperatorBuilder.trigger,
						windowAssigner.getWindowSerializer(new ExecutionConfig()),
						windowOperatorBuilder.inputFieldTypes,
						windowOperatorBuilder.accumulatorTypes,
						windowOperatorBuilder.aggResultTypes,
						windowOperatorBuilder.windowPropertyTypes,
						windowOperatorBuilder.rowtimeIndex,
						windowOperatorBuilder.sendRetraction,
						windowOperatorBuilder.allowedLateness,
						enableSkipSameUBUA
					);
				} else if (windowOperatorBuilder.emitHopWindow) {
					return new HopEmitAggregateWindowOperator(aggregateFunction,
						equaliser,
						windowAssigner,
						windowOperatorBuilder.trigger,
						windowAssigner.getWindowSerializer(new ExecutionConfig()),
						windowOperatorBuilder.inputFieldTypes,
						windowOperatorBuilder.accumulatorTypes,
						windowOperatorBuilder.aggResultTypes,
						windowOperatorBuilder.windowPropertyTypes,
						windowOperatorBuilder.rowtimeIndex,
						windowOperatorBuilder.sendRetraction,
						windowOperatorBuilder.allowedLateness,
						enableSkipSameUBUA);
				} else {
					//noinspection unchecked
					return new AggregateWindowOperator(
						aggregateFunction,
						equaliser,
						windowAssigner,
						windowOperatorBuilder.trigger,
						windowAssigner.getWindowSerializer(new ExecutionConfig()),
						windowOperatorBuilder.inputFieldTypes,
						windowOperatorBuilder.accumulatorTypes,
						windowOperatorBuilder.aggResultTypes,
						windowOperatorBuilder.windowPropertyTypes,
						windowOperatorBuilder.rowtimeIndex,
						windowOperatorBuilder.sendRetraction,
						windowOperatorBuilder.allowedLateness,
						enableSkipSameUBUA);
				}
			}
		}

		private boolean isDynamicCumulativeWindowAssignerWithIdle(WindowAssigner windowAssigner) {
			return windowAssigner instanceof DynamicCumulativeWindowAssigner
				&& ((DynamicCumulativeWindowAssigner) windowAssigner).getIdleTime() != Long.MAX_VALUE;
		}

		private boolean isCumulativeWindowWithoutAllowLateness(WindowAssigner windowAssigner) {
			return windowAssigner instanceof CumulativeWindowAssigner && windowOperatorBuilder.allowedLateness == 0L;
		}

		private boolean isCumulativeWindowWithAllowLateness(WindowAssigner windowAssigner) {
			return windowAssigner instanceof CumulativeWindowAssigner && windowOperatorBuilder.allowedLateness > 0L;
		}
	}
}
