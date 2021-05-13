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

import org.apache.flink.api.common.state.MergingState;
import org.apache.flink.api.common.state.State;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Meter;
import org.apache.flink.metrics.MeterView;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.metrics.RecordLatency;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.api.operators.InternalTimer;
import org.apache.flink.streaming.api.operators.InternalTimerService;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.TimestampedCollector;
import org.apache.flink.streaming.api.operators.Triggerable;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.JoinedRow;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.bundle.trigger.BundleTrigger;
import org.apache.flink.table.runtime.operators.bundle.trigger.BundleTriggerCallback;
import org.apache.flink.table.runtime.operators.bundle.trigger.CountBundleTrigger;
import org.apache.flink.table.runtime.operators.window.assigners.MergingWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.PanedWindowAssigner;
import org.apache.flink.table.runtime.operators.window.assigners.WindowAssigner;
import org.apache.flink.table.runtime.operators.window.internal.GeneralWindowProcessFunction;
import org.apache.flink.table.runtime.operators.window.internal.InternalWindowProcessFunction;
import org.apache.flink.table.runtime.operators.window.internal.MergingWindowProcessFunction;
import org.apache.flink.table.runtime.operators.window.internal.PanedWindowProcessFunction;
import org.apache.flink.table.runtime.operators.window.triggers.Trigger;
import org.apache.flink.table.types.logical.LogicalType;

import java.util.Collection;
import java.util.Map;
import java.util.TreeMap;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * An operator that implements the logic for two stage windowing based on a {@link WindowAssigner} and
 * {@link Trigger}.
 *
 * <p>Two-stage window, mainly to solve the problem of reduced task performance in the case of data skew.
 *
 * <p>Only Support Tumble Window Aggregate & Not Table Aggregate.
 *
 * <p>Only Support Row-time.
 *
 * <p>Not Support early-fire & late-fire.
 *
 * <p>Not Support AllowLateness.
 *
 * @param <K> The type of key returned by the {@code KeySelector}.
 * @param <W> The type of {@code Window} that the {@code WindowAssigner} assigns.
 */
public abstract class LocalGlobalAggregateWindowOperator<K, W extends Window>
		extends AbstractStreamOperator<BaseRow>
		implements OneInputStreamOperator<BaseRow, BaseRow>, Triggerable<K, W>, BundleTriggerCallback {

	private static final long serialVersionUID = 1L;

	protected static final String LATE_ELEMENTS_DROPPED_METRIC_NAME = "numLateRecordsDropped";
	protected static final String LATE_ELEMENTS_DROPPED_RATE_METRIC_NAME = "lateRecordsDroppedRate";
	protected static final String LATE_ELEMENTS_DROPPED_DELAY_TIME = "windowDroppedDelayTime";
	protected static final String WATERMARK_LATENCY_METRIC_NAME = "watermarkLatency";

	// ------------------------------------------------------------------------
	// Configuration values and user functions
	// ------------------------------------------------------------------------

	protected final WindowAssigner<W> windowAssigner;

	private final Trigger<W> trigger;

	/** For serializing the window in checkpoints. */
	protected final TypeSerializer<W> windowSerializer;

	private final LogicalType[] inputFieldTypes;

	protected final LogicalType[] accumulatorTypes;

	protected final LogicalType[] aggResultTypes;

	protected final LogicalType[] windowPropertyTypes;

	protected final boolean sendRetraction;

	protected final int rowtimeIndex;

	/**
	 * The allowed lateness for elements. This is used for:
	 * <ul>
	 * <li>Deciding if an element should be dropped from a window due to lateness.
	 * <li>Clearing the state of a window if the system time passes the
	 * {@code window.maxTimestamp + allowedLateness} landmark.
	 * </ul>
	 */
	private final long allowedLateness;

	// --------------------------------------------------------------------------------

	protected transient InternalWindowProcessFunction<K, W> windowFunction;

	/** This is used for emitting elements with a given timestamp. */
	protected transient TimestampedCollector<BaseRow> collector;

	/** Flag to prevent duplicate function.close() calls in close() and dispose(). */
	protected transient boolean functionsClosed = false;

	protected transient InternalTimerService<W> internalTimerService;

	/** mini-batch cache for local & global window agg. */
	protected transient Map<W, Map<K, BaseRow>> accBuffer;
	/** The trigger that determines how many elements should be put into a bundle. */
	protected final BundleTrigger<BaseRow> countBundleTrigger;

	protected transient int numOfElements = 0;

	protected transient TriggerContext triggerContext;

	protected transient JoinedRow reuseOutput;

	/**
	 * The util to compare two BaseRow equals to each other.
	 * As different BaseRow can't be equals directly, we use a code generated util to handle this.
	 */
	protected RecordEqualiser equaliser;
	protected GeneratedRecordEqualiser generatedEqualiser;

	// ------------------------------------------------------------------------
	// Metrics
	// ------------------------------------------------------------------------

	protected transient Counter numLateRecordsDropped;
	protected transient Meter lateRecordsDroppedRate;
	protected transient Gauge<Long> watermarkLatency;
	protected transient RecordLatency droppedDelayTime;

	LocalGlobalAggregateWindowOperator(
			WindowAssigner<W> windowAssigner,
			Trigger<W> trigger,
			TypeSerializer<W> windowSerializer,
			LogicalType[] inputFieldTypes,
			LogicalType[] accumulatorTypes,
			LogicalType[] aggResultTypes,
			LogicalType[] windowPropertyTypes,
			int rowtimeIndex,
			boolean sendRetraction,
			long allowedLateness,
			CountBundleTrigger countBundleTrigger) {
		checkArgument(allowedLateness >= 0);
		this.windowAssigner = checkNotNull(windowAssigner);
		checkArgument(windowAssigner.isEventTime(), "Two-Stage window only support event-time now!");
		this.trigger = checkNotNull(trigger);
		this.windowSerializer = checkNotNull(windowSerializer);
		this.inputFieldTypes = checkNotNull(inputFieldTypes);
		this.accumulatorTypes = checkNotNull(accumulatorTypes);
		this.aggResultTypes = checkNotNull(aggResultTypes);
		this.windowPropertyTypes = checkNotNull(windowPropertyTypes);
		checkArgument(allowedLateness == 0L, "Two-Stage window not support allowedLateness now!");
		this.allowedLateness = allowedLateness;
		checkArgument(!sendRetraction, "Two-Stage window not support retract!");
		this.sendRetraction = sendRetraction;
		this.countBundleTrigger = countBundleTrigger;

		// rowtime index should >= 0 when in event time mode
		checkArgument(!windowAssigner.isEventTime() || rowtimeIndex >= 0);
		this.rowtimeIndex = rowtimeIndex;
//		this.aggType = aggType;
		setChainingStrategy(ChainingStrategy.ALWAYS);
	}

	protected abstract void compileGeneratedCode();

	protected void initAndOpenWindowFunction(
		NamespaceAggsHandleFunction<W> aggWindowAggregator,
		InternalWindowProcessFunction.Context<K, W> windowContext) throws Exception {
		if (windowAssigner instanceof MergingWindowAssigner) {
			this.windowFunction = new MergingWindowProcessFunction<>(
				(MergingWindowAssigner<W>) windowAssigner,
				aggWindowAggregator,
				windowSerializer,
				allowedLateness);
		} else if (windowAssigner instanceof PanedWindowAssigner) {
			this.windowFunction = new PanedWindowProcessFunction<>(
				(PanedWindowAssigner<W>) windowAssigner,
				aggWindowAggregator,
				allowedLateness);
		} else {
			this.windowFunction = new GeneralWindowProcessFunction<>(
				windowAssigner,
				aggWindowAggregator,
				allowedLateness);
		}
		windowFunction.open(windowContext);
	}

	@Override
	public void close() throws Exception {
		super.close();
		collector = null;
		triggerContext = null;
		functionsClosed = true;
		closeWindowAggregator();
	}

	@Override
	public void dispose() throws Exception {
		super.dispose();
		collector = null;
		triggerContext = null;
		if (!functionsClosed) {
			functionsClosed = true;
			closeWindowAggregator();
		}
	}

	protected void registeMetrics() {
		// metrics
		this.numLateRecordsDropped = metrics.counter(LATE_ELEMENTS_DROPPED_METRIC_NAME);
		this.lateRecordsDroppedRate = metrics.meter(
			LATE_ELEMENTS_DROPPED_RATE_METRIC_NAME,
			new MeterView(numLateRecordsDropped));
		this.watermarkLatency = metrics.gauge(WATERMARK_LATENCY_METRIC_NAME, () -> {
			long watermark = internalTimerService.currentWatermark();
			if (watermark < 0) {
				return 0L;
			} else {
				return internalTimerService.currentProcessingTime() - watermark;
			}
		});
		this.droppedDelayTime = metrics.gauge(LATE_ELEMENTS_DROPPED_DELAY_TIME, new RecordLatency(128));
	}

	protected abstract void closeWindowAggregator() throws Exception;

	@Override
	public void onEventTime(InternalTimer<K, W> timer) throws Exception {
		setCurrentKey(timer.getKey());

		triggerContext.window = timer.getNamespace();
		if (triggerContext.onEventTime(timer.getTimestamp())) {
			// fire
			emitWindowResult(triggerContext.window);
		}

		if (windowAssigner.isEventTime()) {
			windowFunction.cleanWindowIfNeeded(triggerContext.window, timer.getTimestamp());
		}
	}

	@Override
	public void onProcessingTime(InternalTimer<K, W> timer) throws Exception {
		throw new UnsupportedOperationException("window local global agg not support proccess time now!");
	}

	protected void initializeMiniBatchCache() throws Exception {
		this.accBuffer = new TreeMap<W, Map<K, BaseRow>>();
		this.countBundleTrigger.registerCallback(this);
		this.countBundleTrigger.reset();
		LOG.info("Window BundleOperator's trigger info: " + countBundleTrigger.explain());
		// counter metric to get the size of bundle
		getRuntimeContext().getMetricGroup().gauge("windowBundleSize", (Gauge<Integer>) () -> numOfElements);
		getRuntimeContext().getMetricGroup().gauge("windowBundleRatio", (Gauge<Double>) () -> {
			int numOfKeys = accBuffer.size();
			if (numOfKeys == 0) {
				return 0.0;
			} else {
				return 1.0 * numOfElements / numOfKeys;
			}
		});
	}

	protected abstract void operatorClearWindowState(W window) throws Exception;

	/**
	 * Emits the window result of the given window.
	 */
	protected abstract void emitWindowResult(W window) throws Exception;

	/**
	 * Registers a timer to cleanup the content of the window.
	 *
	 * @param window the window whose state to discard
	 */
	protected void registerCleanupTimer(W window) {
		long cleanupTime = cleanupTime(window);
		if (cleanupTime == Long.MAX_VALUE) {
			// don't set a GC timer for "end of time"
			return;
		}

		if (windowAssigner.isEventTime()) {
			triggerContext.registerEventTimeTimer(cleanupTime);
		} else {
			triggerContext.registerProcessingTimeTimer(cleanupTime);
		}
	}

	/**
	 * Returns the cleanup time for a window, which is
	 * {@code window.maxTimestamp + allowedLateness}. In
	 * case this leads to a value greated than {@link Long#MAX_VALUE}
	 * then a cleanup time of {@link Long#MAX_VALUE} is
	 * returned.
	 *
	 * @param window the window whose cleanup time we are computing.
	 */
	protected long cleanupTime(W window) {
		if (windowAssigner.isEventTime()) {
			long cleanupTime = Math.max(0, window.maxTimestamp() + allowedLateness);
			return cleanupTime >= window.maxTimestamp() ? cleanupTime : Long.MAX_VALUE;
		} else {
			return Math.max(0, window.maxTimestamp());
		}
	}

	@SuppressWarnings("unchecked")
	protected K currentKey() {
		return (K) getCurrentKey();
	}

	// ------------------------------------------------------------------------------

	/**
	 * {@code TriggerContext} is a utility for handling {@code Trigger} invocations. It can be
	 * reused
	 * by setting the {@code key} and {@code window} fields. No internal state must be kept in
	 * the {@code TriggerContext}
	 */
	protected class TriggerContext implements Trigger.OnMergeContext {

		protected W window;
		protected Collection<W> mergedWindows;

		public void open() throws Exception {
			trigger.open(this);
		}

		boolean onElement(BaseRow row, long timestamp) throws Exception {
			return trigger.onElement(row, timestamp, window);
		}

		boolean onProcessingTime(long time) throws Exception {
			throw new UnsupportedOperationException("Two-Stage window aggregate not support proc-time now!");
		}

		boolean onEventTime(long time) throws Exception {
			return trigger.onEventTime(time, window);
		}

		void onMerge() throws Exception {
			trigger.onMerge(window, this);
		}

		@Override
		public long getCurrentProcessingTime() {
			return internalTimerService.currentProcessingTime();
		}

		@Override
		public long getCurrentWatermark() {
			return internalTimerService.currentWatermark();
		}

		@Override
		public MetricGroup getMetricGroup() {
			return LocalGlobalAggregateWindowOperator.this.getMetricGroup();
		}

		@Override
		public void registerProcessingTimeTimer(long time) {
			throw new UnsupportedOperationException("Two-Stage window aggregate not support proc-time now!");
		}

		@Override
		public void registerEventTimeTimer(long time) {
			internalTimerService.registerEventTimeTimer(window, time);
		}

		@Override
		public void deleteProcessingTimeTimer(long time) {
			throw new UnsupportedOperationException("Two-Stage window aggregate not support proc-time now!");
		}

		@Override
		public void deleteEventTimeTimer(long time) {
			internalTimerService.deleteEventTimeTimer(window, time);
		}

		public void clear() throws Exception {
			trigger.clear(window);
		}

		@Override
		public <S extends State> S getPartitionedState(StateDescriptor<S, ?> stateDescriptor) {
			throw new UnsupportedOperationException("window local global agg operator not support partition state now!");
		}

		@Override
		public <S extends MergingState<?, ?>> void mergePartitionedState(
				StateDescriptor<S, ?> stateDescriptor) {
			throw new UnsupportedOperationException("window local global agg operator not support partition state now!");
		}
	}


	// ------------------------------------------------------------------------------
	// Visible For Testing
	// ------------------------------------------------------------------------------

	protected Counter getNumLateRecordsDropped() {
		return numLateRecordsDropped;
	}

	protected Gauge<Long> getWatermarkLatency() {
		return watermarkLatency;
	}

}
