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
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunctionBase;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.bundle.trigger.CountBundleTrigger;
import org.apache.flink.table.runtime.operators.window.assigners.InternalTimeWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.TumblingWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.WindowAssigner;
import org.apache.flink.table.runtime.operators.window.triggers.EventTimeTriggers;
import org.apache.flink.table.runtime.operators.window.triggers.Trigger;
import org.apache.flink.table.types.logical.LogicalType;

import java.time.Duration;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * The {@link LocalGlobalWindowOperatorBuilder} is used to build {@link WindowOperator} fluently.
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
public class LocalGlobalWindowOperatorBuilder {
	protected LogicalType[] inputFieldTypes;
	protected WindowAssigner<?> windowAssigner;
	protected Trigger<?> trigger;
	protected LogicalType[] accumulatorTypes;
	protected LogicalType[] aggResultTypes;
	protected LogicalType[] windowPropertyTypes;
	protected long allowedLateness = 0L;
	protected boolean sendRetraction = false;
	protected int rowtimeIndex = -1;
	protected CountBundleTrigger countBundleTrigger;

	public static LocalGlobalWindowOperatorBuilder builder() {
		return new LocalGlobalWindowOperatorBuilder();
	}

	public LocalGlobalWindowOperatorBuilder withInputFields(LogicalType[] inputFieldTypes) {
		this.inputFieldTypes = inputFieldTypes;
		return this;
	}

	public LocalGlobalWindowOperatorBuilder tumble(Duration size) {
		checkArgument(windowAssigner == null);
		this.windowAssigner = TumblingWindowAssigner.of(size);
		return this;
	}

	public LocalGlobalWindowOperatorBuilder assigner(WindowAssigner<?> windowAssigner) {
		checkArgument(this.windowAssigner == null);
		checkNotNull(windowAssigner);
		this.windowAssigner = windowAssigner;
		return this;
	}

	public LocalGlobalWindowOperatorBuilder triggering(Trigger<?> trigger) {
		checkNotNull(trigger);
		this.trigger = trigger;
		return this;
	}

	public LocalGlobalWindowOperatorBuilder withEventTime(int rowtimeIndex) {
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

	public LocalGlobalWindowOperatorBuilder withAllowedLateness(Duration allowedLateness) {
		checkArgument(!allowedLateness.isNegative());
		if (allowedLateness.toMillis() > 0) {
			this.allowedLateness = allowedLateness.toMillis();
			// allow late element, which means this window will send retractions
			this.sendRetraction = true;
		}
		return this;
	}

	public LocalGlobalWindowOperatorBuilder withCountBundleTrigger(CountBundleTrigger countBundleTrigger) {
		this.countBundleTrigger = countBundleTrigger;
		return this;
	}

	public LocalGlobalWindowOperatorBuilder withSendRetraction() {
		this.sendRetraction = true;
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

	public LocalGlobalAggregateWindowOperatorBuilder aggregate(
		GeneratedNamespaceAggsHandleFunction<?> localGeneratedAggregateFunction,
		GeneratedNamespaceAggsHandleFunction<?> globalGeneratedAggregateFunction,
		GeneratedRecordEqualiser generatedEqualiser,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes) {

		aggregate(accumulatorTypes, aggResultTypes, windowPropertyTypes);
		return new LocalGlobalAggregateWindowOperatorBuilder(localGeneratedAggregateFunction,
			globalGeneratedAggregateFunction, generatedEqualiser, this);
	}

	@VisibleForTesting
	LocalGlobalAggregateWindowOperator aggregateAndBuild(
		NamespaceAggsHandleFunctionBase<?> aggregateFunction,
		RecordEqualiser equaliser,
		LogicalType[] accumulatorTypes,
		LogicalType[] aggResultTypes,
		LogicalType[] windowPropertyTypes) {
		aggregate(accumulatorTypes, aggResultTypes, windowPropertyTypes);
		return new LocalGlobalAggregateWindowOperatorBuilder((NamespaceAggsHandleFunction) aggregateFunction,
			equaliser, this).build();
	}

	/**
	 * The builder which is used to build {@link GlobalAggregateWindowOperator} or {@link LocalAggregateWindowOperator} fluently.
	 */
	public static class LocalGlobalAggregateWindowOperatorBuilder {
		private NamespaceAggsHandleFunction<?> aggregateFunction;
		private GeneratedNamespaceAggsHandleFunction<?> localGeneratedAggregateFunction;
		private GeneratedNamespaceAggsHandleFunction<?> globalGeneratedAggregateFunction;
		private RecordEqualiser equaliser;
		private GeneratedRecordEqualiser generatedEqualiser;
		private LocalGlobalWindowOperatorBuilder windowOperatorBuilder;

		public LocalGlobalAggregateWindowOperatorBuilder(
			GeneratedNamespaceAggsHandleFunction<?> localGeneratedAggregateFunction,
			GeneratedNamespaceAggsHandleFunction<?> globalGeneratedAggregateFunction,
			GeneratedRecordEqualiser generatedEqualiser,
			LocalGlobalWindowOperatorBuilder windowOperatorBuilder) {
			this.localGeneratedAggregateFunction = localGeneratedAggregateFunction;
			this.globalGeneratedAggregateFunction = globalGeneratedAggregateFunction;
			this.generatedEqualiser = generatedEqualiser;
			this.windowOperatorBuilder = windowOperatorBuilder;
		}

		public LocalGlobalAggregateWindowOperatorBuilder(
			NamespaceAggsHandleFunction<?> localGeneratedAggregateFunction,
			RecordEqualiser equaliser,
			LocalGlobalWindowOperatorBuilder windowOperatorBuilder) {
			this.aggregateFunction = localGeneratedAggregateFunction;
			this.equaliser = equaliser;
			this.windowOperatorBuilder = windowOperatorBuilder;
		}

		public LocalGlobalAggregateWindowOperator build() {
			checkNotNull(windowOperatorBuilder.trigger, "trigger is not set");
			if (aggregateFunction != null && equaliser != null) {
				return new LocalAggregateWindowOperator(
					aggregateFunction,
					equaliser,
					windowOperatorBuilder.windowAssigner,
					windowOperatorBuilder.trigger,
					windowOperatorBuilder.windowAssigner.getWindowSerializer(new ExecutionConfig()),
					windowOperatorBuilder.inputFieldTypes,
					windowOperatorBuilder.accumulatorTypes,
					windowOperatorBuilder.aggResultTypes,
					windowOperatorBuilder.windowPropertyTypes,
					windowOperatorBuilder.rowtimeIndex,
					windowOperatorBuilder.sendRetraction,
					windowOperatorBuilder.allowedLateness,
					windowOperatorBuilder.countBundleTrigger
				);
			}
			if (localGeneratedAggregateFunction != null && globalGeneratedAggregateFunction != null
				&& generatedEqualiser != null) {
				return new GlobalAggregateWindowOperator(
					localGeneratedAggregateFunction,
					globalGeneratedAggregateFunction,
					generatedEqualiser,
					windowOperatorBuilder.windowAssigner,
					windowOperatorBuilder.trigger,
					windowOperatorBuilder.windowAssigner.getWindowSerializer(new ExecutionConfig()),
					windowOperatorBuilder.inputFieldTypes,
					windowOperatorBuilder.accumulatorTypes,
					windowOperatorBuilder.aggResultTypes,
					windowOperatorBuilder.windowPropertyTypes,
					windowOperatorBuilder.rowtimeIndex,
					windowOperatorBuilder.sendRetraction,
					windowOperatorBuilder.allowedLateness,
					windowOperatorBuilder.countBundleTrigger);
			} else if (localGeneratedAggregateFunction != null && generatedEqualiser != null) {
				//noinspection unchecked
				return new LocalAggregateWindowOperator(
					localGeneratedAggregateFunction,
					generatedEqualiser,
					windowOperatorBuilder.windowAssigner,
					windowOperatorBuilder.trigger,
					windowOperatorBuilder.windowAssigner.getWindowSerializer(new ExecutionConfig()),
					windowOperatorBuilder.inputFieldTypes,
					windowOperatorBuilder.accumulatorTypes,
					windowOperatorBuilder.aggResultTypes,
					windowOperatorBuilder.windowPropertyTypes,
					windowOperatorBuilder.rowtimeIndex,
					windowOperatorBuilder.sendRetraction,
					windowOperatorBuilder.allowedLateness,
					windowOperatorBuilder.countBundleTrigger);
			} else {
				throw new UnsupportedOperationException(
					"window local global agg not support aggregate function init LocalGlobalAggregateWindowOperator function now!");
			}
		}
	}
}
