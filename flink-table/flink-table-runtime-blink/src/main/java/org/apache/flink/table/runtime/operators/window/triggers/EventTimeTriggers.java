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

package org.apache.flink.table.runtime.operators.window.triggers;

import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.state.ReducingState;
import org.apache.flink.api.common.state.ReducingStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.table.runtime.operators.window.TimeWindow;
import org.apache.flink.table.runtime.operators.window.Window;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A {@link Trigger} that reacts to event-time timers.
 * The behavior can be one of the following:
 * <p><ul>
 *      <li/> fire when the watermark passes the end of the window ({@link EventTimeTriggers#afterEndOfWindow()}),
 * </ul></p>
 * In the first case, the trigger can also specify an <tt>early</tt> and a <tt>late</tt> trigger.
 * The <tt>early trigger</tt> will be responsible for specifying when the trigger should fire in the period
 * between the beginning of the window and the time when the watermark passes the end of the window.
 * The <tt>late trigger</tt> takes over after the watermark passes the end of the window, and specifies when
 * the trigger should fire in the period between the <tt>endOfWindow</tt> and <tt>endOfWindow + allowedLateness</tt>.
 */
public class EventTimeTriggers {

	protected static final Logger LOG = LoggerFactory.getLogger(EventTimeTriggers.class);

	private static final String TO_STRING = "EventTime.afterEndOfWindow()";

	/**
	 * This class should never be instantiated.
	 */
	private EventTimeTriggers() {}

	/**
	 * Creates a trigger that fires when the watermark passes the end of the window.
	 */
	public static <W extends Window> AfterEndOfWindow<W> afterEndOfWindow() {
		return new AfterEndOfWindow<>();
	}

	/**
	 * Creates a trigger that fires by a certain event time interval after reception of the first element.
	 * @param time the certain interval
	 */
	public static <W extends Window> AfterFirstElementPeriodic every(Duration time) {
		return new AfterFirstElementPeriodic(time.toMillis());
	}

	/**
	 * A {@link Trigger} that fires once the watermark passes the end of the window
	 * to which a pane belongs.
	 *
	 * @see org.apache.flink.streaming.api.watermark.Watermark
	 */
	public static final class AfterEndOfWindow<W extends Window> extends Trigger<W> {

		private static final long serialVersionUID = -6379468077823588591L;

		/**
		 * Creates a new {@code Trigger} like the this, except that it fires repeatedly whenever
		 * the given {@code Trigger} fires before the watermark has passed the end of the window.
		 */
		public AfterEndOfWindowNoLate<W> withEarlyFirings(Trigger<W> earlyFirings) {
			checkNotNull(earlyFirings);
			return new AfterEndOfWindowNoLate<>(earlyFirings);
		}

		/**
		 * Creates a new {@code Trigger} like the this, except that it fires repeatedly whenever
		 * the given {@code Trigger} fires after the watermark has passed the end of the window.
		 */
		public Trigger<W> withLateFirings(Trigger<W> lateFirings) {
			checkNotNull(lateFirings);
			if (lateFirings instanceof ElementTriggers.EveryElement) {
				// every-element late firing can be ignored
				return this;
			} else {
				return new AfterEndOfWindowEarlyAndLate<>(null, lateFirings);
			}
		}

		private TriggerContext ctx;

		@Override
		public void open(TriggerContext ctx) throws Exception {
			this.ctx = ctx;
		}

		@Override
		public boolean onElement(Object element, long timestamp, W window) throws Exception {
			if (window.maxTimestamp() <= ctx.getCurrentWatermark()) {
				// if the watermark is already past the window fire immediately
				return true;
			} else {
				ctx.registerEventTimeTimer(window.maxTimestamp());
				return false;
			}
		}

		@Override
		public boolean onProcessingTime(long time, W window) throws Exception {
			return false;
		}

		@Override
		public boolean onEventTime(long time, W window) throws Exception {
			return time == window.maxTimestamp();
		}

		@Override
		public void clear(W window) throws Exception {
			ctx.deleteEventTimeTimer(window.maxTimestamp());
		}

		@Override
		public boolean canMerge() {
			return true;
		}

		@Override
		public void onMerge(W window, OnMergeContext mergeContext) throws Exception {
			ctx.registerEventTimeTimer(window.maxTimestamp());
		}

		@Override
		public String toString() {
			return TO_STRING;
		}
	}

	/**
	 * A composite {@link Trigger} that consist of AfterEndOfWindow and a early trigger and late trigger.
	 */
	public static final class AfterEndOfWindowEarlyAndLate<W extends Window> extends Trigger<W> {

		private static final long serialVersionUID = -800582945577030338L;

		private final Trigger<W> earlyTrigger;
		private final Trigger<W> lateTrigger;
		private final ValueStateDescriptor<Boolean> hasFiredOnTimeStateDesc;

		private transient TriggerContext ctx;

		AfterEndOfWindowEarlyAndLate(Trigger<W> earlyTrigger, Trigger<W> lateTrigger) {
			this.earlyTrigger = earlyTrigger;
			this.lateTrigger = lateTrigger;
			this.hasFiredOnTimeStateDesc = new ValueStateDescriptor<>("eventTime-afterEOW", Types.BOOLEAN);
		}

		@Override
		public void open(TriggerContext ctx) throws Exception {
			this.ctx = ctx;
			if (earlyTrigger != null) {
				earlyTrigger.open(ctx);
			}
			if (lateTrigger != null) {
				lateTrigger.open(ctx);
			}
		}

		@Override
		public boolean onElement(Object element, long timestamp, W window) throws Exception {
			Boolean hasFired = ctx.getPartitionedState(hasFiredOnTimeStateDesc).value();
			if (hasFired != null && hasFired) {
				// this is to cover the case where we recover from a failure and the watermark
				// is Long.MIN_VALUE but the window is already in the late phase.
				return lateTrigger != null && lateTrigger.onElement(element, timestamp, window);
			} else {
				if (window.maxTimestamp() <= ctx.getCurrentWatermark()) {
					// we are in the late phase

					// if there is no late trigger then we fire on every late element
					// This also covers the case of recovery after a failure
					// where the currentWatermark will be Long.MIN_VALUE
					return true;
				} else {
					// we are in the early phase
					ctx.registerEventTimeTimer(window.maxTimestamp());
					return earlyTrigger != null && earlyTrigger.onElement(element, timestamp, window);
				}
			}
		}

		@Override
		public boolean onProcessingTime(long time, W window) throws Exception {
			Boolean hasFired = ctx.getPartitionedState(hasFiredOnTimeStateDesc).value();
			if (hasFired != null && hasFired) {
				// late fire
				return lateTrigger != null && lateTrigger.onProcessingTime(time, window);
			} else {
				// early fire
				return earlyTrigger != null && earlyTrigger.onProcessingTime(time, window);
			}
		}

		@Override
		public boolean onEventTime(long time, W window) throws Exception {
			ValueState<Boolean> hasFiredState = ctx.getPartitionedState(hasFiredOnTimeStateDesc);
			Boolean hasFired = hasFiredState.value();
			if (hasFired != null && hasFired) {
				// late fire
				return lateTrigger != null && lateTrigger.onEventTime(time, window);
			} else {
				if (time == window.maxTimestamp()) {
					// fire on time and update state
					hasFiredState.update(true);
					return true;
				} else {
					// early fire
					return earlyTrigger != null && earlyTrigger.onEventTime(time, window);
				}
			}
		}

		@Override
		public boolean canMerge() {
			return (earlyTrigger == null || earlyTrigger.canMerge()) &&
				(lateTrigger == null || lateTrigger.canMerge());
		}

		@Override
		public void onMerge(W window, OnMergeContext mergeContext) throws Exception {
			if (earlyTrigger != null) {
				earlyTrigger.onMerge(window, mergeContext);
			}
			if (lateTrigger != null) {
				lateTrigger.onMerge(window, mergeContext);
			}

			// we assume that the new merged window has not fired yet its on-time timer.
			ctx.getPartitionedState(hasFiredOnTimeStateDesc).update(false);

			ctx.registerEventTimeTimer(window.maxTimestamp());
		}

		@Override
		public void clear(W window) throws Exception {
			if (earlyTrigger != null) {
				earlyTrigger.clear(window);
			}
			if (lateTrigger != null) {
				lateTrigger.clear(window);
			}
			ctx.deleteEventTimeTimer(window.maxTimestamp());
			ctx.getPartitionedState(hasFiredOnTimeStateDesc).clear();
		}

		@Override
		public String toString() {
			StringBuilder builder = new StringBuilder(TO_STRING);
			if (earlyTrigger != null) {
				builder
					.append(".withEarlyFirings(")
					.append(earlyTrigger)
					.append(")");
			}
			if (lateTrigger != null) {
				builder
					.append(".withLateFirings(")
					.append(lateTrigger)
					.append(")");
			}
			return builder.toString();
		}
	}

	/**
	 * A composite {@link Trigger} that consist of AfterEndOfWindow and a late trigger.
	 */
	public static final class AfterEndOfWindowNoLate<W extends Window> extends Trigger<W> {

		private static final long serialVersionUID = -4334481808648361926L;

		/**
		 * Creates a new {@code Trigger} like the this, except that it fires repeatedly whenever
		 * the given {@code Trigger} fires after the watermark has passed the end of the window.
		 */
		public Trigger<W> withLateFirings(Trigger<W> lateFirings) {
			checkNotNull(lateFirings);
			if (lateFirings instanceof ElementTriggers.EveryElement) {
				// every-element late firing can be ignored
				return this;
			} else {
				return new AfterEndOfWindowEarlyAndLate<>(earlyTrigger, lateFirings);
			}
		}

		// early trigger is always not null
		private final Trigger<W> earlyTrigger;
		private TriggerContext ctx;

		private AfterEndOfWindowNoLate(Trigger<W> earlyTrigger) {
			checkNotNull(earlyTrigger);
			this.earlyTrigger = earlyTrigger;
		}

		@Override
		public void open(TriggerContext ctx) throws Exception {
			this.ctx = ctx;
			earlyTrigger.open(ctx);
		}

		@Override
		public boolean onElement(Object element, long timestamp, W window) throws Exception {
			if (window.maxTimestamp() <= ctx.getCurrentWatermark()) {
				// the on-time firing
				return true;
			} else {
				// this is an early element so register the timer and let the early trigger decide
				ctx.registerEventTimeTimer(window.maxTimestamp());
				return earlyTrigger.onElement(element, timestamp, window);
			}
		}

		@Override
		public boolean onProcessingTime(long time, W window) throws Exception {
			return earlyTrigger.onProcessingTime(time, window);
		}

		@Override
		public boolean onEventTime(long time, W window) throws Exception {
			return time == window.maxTimestamp() || earlyTrigger.onEventTime(time, window);
		}

		@Override
		public boolean canMerge() {
			return earlyTrigger.canMerge();
		}

		@Override
		public void onMerge(W window, OnMergeContext mergeContext) throws Exception {
			ctx.registerEventTimeTimer(window.maxTimestamp());
			earlyTrigger.onMerge(window, mergeContext);
		}

		@Override
		public void clear(W window) throws Exception {
			ctx.deleteEventTimeTimer(window.maxTimestamp());
			earlyTrigger.clear(window);
		}

		@Override
		public String toString() {
			return TO_STRING + ".withEarlyFirings(" + earlyTrigger + ")";
		}
	}

	/**
	 * Trigger every a given event time interval, the first trigger time is interval
	 * after the first element in the pane.
	 * This is only for window early-fire, not late-fire.
	 * if the first element' timestamp + interval > window.maxTimestamp(),
	 * we will optimize to the max of window.getStart() + interval and currentWatermark + interval.
	 */
	public static final class AfterFirstElementPeriodic extends Trigger<TimeWindow> {

		private static final long serialVersionUID = -4710472821577125673L;

		private final long interval;
		private final ReducingStateDescriptor<Long> nextFiringStateDesc;

		private transient TriggerContext ctx;

		AfterFirstElementPeriodic(long interval) {
			checkArgument(interval > 0);
			this.interval = interval;
			this.nextFiringStateDesc = new ReducingStateDescriptor<>(
				"eventTime-every-" + interval, new Min(), LongSerializer.INSTANCE);
		}

		@Override
		public void open(TriggerContext ctx) throws Exception {
			this.ctx = ctx;
		}

		@Override
		public boolean onElement(Object element, long timestamp, TimeWindow window) throws Exception {
			if (window.maxTimestamp() <= ctx.getCurrentWatermark()) {
				// if the watermark is already past the window fire immediately
				return true;
			} else {
				ctx.registerEventTimeTimer(window.maxTimestamp());
			}

			ReducingState<Long> fireTimestamp = ctx.getPartitionedState(nextFiringStateDesc);
			if (fireTimestamp.get() == null) {
				long start = timestamp - (timestamp % interval);
				long nextFireTimestamp = start + interval;
				// event time only support early-fire now, so nextFireTimestamp must less than window.maxTimestamp.
				// if use two layers window agg and enabled event time early-fire,
				// the first layer window agg will emit window.maxTimestamp as the row time of second layer window agg,
				// then the nextFireTimestamp of second window agg is more than window.maxTimestamp(),
				// we will lost the early-fire for the second window, so we need adjust nextFireTimestamp.
				// case 1: if the first layer window agg input first record timestamp = window.maxTimestamp - 1,
				//         then nextFireTimestamp will more than window.maxTimestamp(),
				//         currentWatermark should be Long.MIN, so nextFireTimestamp will be (window.getStart() + interval).
				// case 2: the second window timestamp = window.maxTimestamp - 1, but currentWatermark should not Long.MIN,
				//         so nextFireTimestamp will be (ctx.getCurrentWatermark() + interval).
				if (nextFireTimestamp > window.maxTimestamp()) {
					long optimizedNextFireTimestamp = Math.max((window.getStart() + interval),
						(ctx.getCurrentWatermark() + interval));
					LOG.warn("##### Kwai Flink SQL: nextFireTimestamp {} > window.maxTimestamp {}" +
						", register event timer {}", nextFireTimestamp, window.maxTimestamp(), optimizedNextFireTimestamp);
					nextFireTimestamp = optimizedNextFireTimestamp;
				}
				ctx.registerEventTimeTimer(nextFireTimestamp);
				fireTimestamp.add(nextFireTimestamp);
			}
			return false;
		}

		@Override
		public boolean onProcessingTime(long time, TimeWindow window) throws Exception {
			return false;
		}

		@Override
		public boolean onEventTime(long time, TimeWindow window) throws Exception {
			if (time == window.maxTimestamp()){
				return true;
			}
			ReducingState<Long> nextFiring = ctx.getPartitionedState(nextFiringStateDesc);
			//on bounded stream, will send Long.MAX as watermark when finish.
			if (Long.MAX_VALUE == ctx.getCurrentWatermark()) {
				nextFiring.clear();
				return true;
			}
			Long timer = nextFiring.get();
			if (timer != null && timer == time) {
				long newTimer = time + interval;
				// if newTimer <= currentWatermark, we should adjust newTimer be more than currentWatermark,
				// otherwise onEventTime will be trigger very frequently by watermark.
				// such as newTimer is 1, but watermark is 1000, and interval is 10;
				// This case is likely to happen in the second window.
				if (newTimer <= ctx.getCurrentWatermark()) {
					long start = ctx.getCurrentWatermark() - (ctx.getCurrentWatermark() % interval);
					newTimer = start + interval;
				}
				// event time only support early-fire now, if newTimer > window.maxTimestamp, not register next timer.
				if (newTimer > window.maxTimestamp()) {
					nextFiring.clear();
					return true;
				}
				ctx.registerEventTimeTimer(newTimer);
				nextFiring.clear();
				nextFiring.add(newTimer);
				return true;
			} else {
				return false;
			}
		}

		@Override
		public boolean canMerge() {
			return true;
		}

		@Override
		public void onMerge(TimeWindow window, OnMergeContext mergeContext) throws Exception {
			mergeContext.mergePartitionedState(nextFiringStateDesc);

			// after merge, the merged state will be stored in current window
			Long nextTimer = ctx.getPartitionedState(nextFiringStateDesc).get();
			if (nextTimer != null) {
				ctx.registerEventTimeTimer(nextTimer);
			}
		}

		@Override
		public void clear(TimeWindow window) throws Exception {
			ReducingState<Long> nextFiring = ctx.getPartitionedState(nextFiringStateDesc);
			Long timer = nextFiring.get();
			if (timer != null) {
				ctx.deleteEventTimeTimer(timer);
				nextFiring.clear();
			}
		}

		@Override
		public String toString() {
			return "EventTime.every(" + interval + ")";
		}

		private static class Min implements ReduceFunction<Long> {
			private static final long serialVersionUID = 1L;

			@Override
			public Long reduce(Long value1, Long value2) throws Exception {
				return Math.min(value1, value2);
			}

		}
	}
}
