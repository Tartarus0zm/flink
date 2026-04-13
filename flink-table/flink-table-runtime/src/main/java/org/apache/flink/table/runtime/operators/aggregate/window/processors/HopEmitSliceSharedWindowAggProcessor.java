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

package org.apache.flink.table.runtime.operators.aggregate.window.processors;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.runtime.state.internal.InternalValueState;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.generated.GeneratedNamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.aggregate.window.buffers.WindowBuffer;
import org.apache.flink.table.runtime.operators.window.slicing.SliceAssigners;
import org.apache.flink.table.runtime.operators.window.slicing.SliceSharedAssigner;
import org.apache.flink.table.runtime.util.TimeWindowUtil;
import org.apache.flink.table.types.logical.LogicalType;

import java.time.ZoneId;

/**
 * A HOP_EMIT variant of {@link SliceSharedWindowAggProcessor} that implements deduplication and
 * idle timeout for hopping windows.
 *
 * <p>Key behaviors:
 *
 * <ul>
 *   <li>Always registers the next window timer (even for empty windows), unlike the standard
 *       hopping processor which skips empty windows.
 *   <li>Deduplicates output: only emits when agg result changes compared to previous emission.
 *   <li>Idle timeout: when no data arrives for a full window duration, emits an empty/null message
 *       and clears per-key states.
 * </ul>
 */
public class HopEmitSliceSharedWindowAggProcessor extends SliceSharedWindowAggProcessor {
    private static final long serialVersionUID = 1L;

    /** Serializer for the previously emitted agg result (agg-only fields, no window properties). */
    private final TypeSerializer<RowData> hopEmitPreviousValueSerializer;

    /** Generated code for the agg-only field equaliser, instantiated in {@link #open}. */
    private final GeneratedRecordEqualiser generatedHopEmitEqualiser;

    /** Logical types of aggregate result fields, used to create FieldGetters for projection. */
    private final LogicalType[] aggResultTypes;

    /** Window size in milliseconds, derived from {@link SliceAssigners.HoppingSliceAssigner}. */
    private final long windowSize;

    /** Field getters for projecting agg-only fields from full result row. */
    private transient RowData.FieldGetter[] aggFieldGetters;

    /** Per-key state: tracks the latest slice end timestamp when data arrived for this key. */
    private transient InternalValueState<RowData, Long, Long> latestSliceInputTimeState;

    /** Per-key state: stores the previously emitted agg result for cross-window deduplication. */
    private transient InternalValueState<RowData, Long, RowData> previousEmitValueState;

    /** Instantiated equaliser for comparing agg-only fields between consecutive windows. */
    private transient RecordEqualiser hopEmitEqualiser;

    public HopEmitSliceSharedWindowAggProcessor(
            GeneratedNamespaceAggsHandleFunction<Long> genAggsHandler,
            WindowBuffer.Factory bufferFactory,
            SliceSharedAssigner sliceAssigner,
            TypeSerializer<RowData> accSerializer,
            TypeSerializer<RowData> previousValueSerializer,
            GeneratedRecordEqualiser equaliser,
            int indexOfCountStar,
            ZoneId shiftTimeZone,
            TypeSerializer<RowData> hopEmitPreviousValueSerializer,
            GeneratedRecordEqualiser hopEmitEqualiser,
            LogicalType[] aggResultTypes) {
        super(
                genAggsHandler,
                bufferFactory,
                sliceAssigner,
                accSerializer,
                previousValueSerializer,
                equaliser,
                indexOfCountStar,
                shiftTimeZone);
        this.hopEmitPreviousValueSerializer = hopEmitPreviousValueSerializer;
        this.generatedHopEmitEqualiser = hopEmitEqualiser;
        this.aggResultTypes = aggResultTypes;

        // Derive window size from the assigner.
        // For HoppingSliceAssigner, getLastWindowEnd(sliceEndInterval) = size.
        if (sliceAssigner instanceof SliceAssigners.HoppingSliceAssigner) {
            SliceAssigners.HoppingSliceAssigner hoppingAssigner =
                    (SliceAssigners.HoppingSliceAssigner) sliceAssigner;
            this.windowSize =
                    hoppingAssigner.getLastWindowEnd(hoppingAssigner.getSliceEndInterval());
        } else {
            throw new IllegalArgumentException(
                    "HopEmitSliceSharedWindowAggProcessor requires a HoppingSliceAssigner");
        }
    }

    @Override
    public void open(Context<Long> context) throws Exception {
        super.open(context);

        // Use a fixed namespace (0L) for per-key states since these are NOT per-window.
        final LongSerializer namespaceSerializer = LongSerializer.INSTANCE;

        ValueState<Long> latestSliceInputTime =
                context.getKeyedStateBackend()
                        .getOrCreateKeyedState(
                                namespaceSerializer,
                                new ValueStateDescriptor<>(
                                        "hop-emit-latest-slice-input-time",
                                        LongSerializer.INSTANCE));
        this.latestSliceInputTimeState =
                (InternalValueState<RowData, Long, Long>) latestSliceInputTime;

        ValueState<RowData> previousEmitValue =
                context.getKeyedStateBackend()
                        .getOrCreateKeyedState(
                                namespaceSerializer,
                                new ValueStateDescriptor<>(
                                        "hop-emit-previous-value", hopEmitPreviousValueSerializer));
        this.previousEmitValueState =
                (InternalValueState<RowData, Long, RowData>) previousEmitValue;

        this.hopEmitEqualiser =
                generatedHopEmitEqualiser.newInstance(
                        context.getRuntimeContext().getUserCodeClassLoader());

        // Initialize field getters for projecting agg-only fields
        this.aggFieldGetters = new RowData.FieldGetter[aggResultTypes.length];
        for (int i = 0; i < aggResultTypes.length; i++) {
            this.aggFieldGetters[i] = RowData.createFieldGetter(aggResultTypes[i], i);
        }
    }

    @Override
    public boolean processElement(RowData key, RowData element) throws Exception {
        boolean isDropped = super.processElement(key, element);
        if (!isDropped) {
            // Update the latest input time for this key.
            // Use the assigned slice end as the "input time" marker.
            long sliceEnd = sliceAssigner.assignSliceEnd(element, clockService);
            setLatestSliceInputTime(sliceEnd);
        }
        return isDropped;
    }

    @Override
    public void fireWindow(Long windowEnd, long triggerTime) throws Exception {
        // Merge slices for this window (same as parent)
        sliceSharedAssigner.mergeSlices(windowEnd, this);
        // Get aggregated result: [aggField0, ..., window_start, window_end, window_time]
        RowData aggResult = aggregator.getValue(windowEnd);

        boolean windowEmpty = isWindowEmpty();

        if (!windowEmpty) {
            // Window has data — check deduplication
            GenericRowData projectedAgg = projectAggFields(aggResult);
            RowData previousAgg = getPreviousEmitValue();

            if (previousAgg == null || !hopEmitEqualiser.equals(projectedAgg, previousAgg)) {
                setPreviousEmitValue(projectedAgg);
                collect(aggResult);
            }
            // else: same as previous — deduplicate (skip emission)

            // Register the next window timer to keep firing even when no new data arrives.
            // This enables idle timeout detection.
            registerNextWindowTimer(windowEnd);
        } else {
            // Window is empty — check for idle timeout.
            // latestSliceInputTime is stored as sliceEnd in shifted time coordinate.
            // triggerTime is in epoch millis, so convert to shifted time for comparison.
            Long latestInputTime = getLatestSliceInputTime();
            long shiftedTriggerTime =
                    TimeWindowUtil.toUtcTimestampMills(triggerTime, shiftTimeZone);
            if (latestInputTime != null && (shiftedTriggerTime - latestInputTime) >= windowSize) {
                // Key has been idle for at least one full window — emit empty message
                aggregator.setAccumulators(windowEnd, aggregator.createAccumulators());
                RowData emptyResult = aggregator.getValue(windowEnd);
                collect(emptyResult);
                clearHopEmitStates();
                // After idle timeout, do NOT register next timer — state is cleared.
            } else if (latestInputTime != null) {
                // Not yet timed out — keep registering to detect future idle timeout.
                registerNextWindowTimer(windowEnd);
            }
            // If no latestInputTime, this key has already been cleaned up — don't register.
        }
    }

    /**
     * Projects only the aggregate result fields from the full result row, excluding window
     * properties (window_start, window_end, window_time).
     */
    private GenericRowData projectAggFields(RowData fullResult) {
        GenericRowData projected = new GenericRowData(aggResultTypes.length);
        for (int i = 0; i < aggResultTypes.length; i++) {
            projected.setField(i, aggFieldGetters[i].getFieldOrNull(fullResult));
        }
        return projected;
    }

    private boolean isWindowEmpty() {
        return emptySupplier.get();
    }

    /**
     * Registers a timer for the next window after the given windowEnd. Guards against overflow and
     * Long.MAX_VALUE watermark (bounded source end) to prevent infinite timer cascades.
     */
    private void registerNextWindowTimer(long windowEnd) {
        long sliceInterval = sliceAssigner.getSliceEndInterval();
        long nextWindowEnd = windowEnd + sliceInterval;
        // Guard: don't register if it would overflow or exceed a reasonable bound
        if (nextWindowEnd <= windowEnd || nextWindowEnd == Long.MAX_VALUE) {
            return;
        }
        if (sliceSharedAssigner.isEventTime()) {
            windowTimerService.registerEventTimeWindowTimer(nextWindowEnd);
        } else {
            windowTimerService.registerProcessingTimeWindowTimer(nextWindowEnd);
        }
    }

    // --- Per-key state helpers using a fixed namespace (0L) ---

    private Long getLatestSliceInputTime() throws Exception {
        latestSliceInputTimeState.setCurrentNamespace(0L);
        return latestSliceInputTimeState.value();
    }

    private void setLatestSliceInputTime(long sliceEnd) throws Exception {
        latestSliceInputTimeState.setCurrentNamespace(0L);
        Long current = latestSliceInputTimeState.value();
        if (current == null || sliceEnd > current) {
            latestSliceInputTimeState.update(sliceEnd);
        }
    }

    private RowData getPreviousEmitValue() throws Exception {
        previousEmitValueState.setCurrentNamespace(0L);
        return previousEmitValueState.value();
    }

    private void setPreviousEmitValue(RowData value) throws Exception {
        previousEmitValueState.setCurrentNamespace(0L);
        previousEmitValueState.update(value);
    }

    private void clearHopEmitStates() throws Exception {
        latestSliceInputTimeState.setCurrentNamespace(0L);
        latestSliceInputTimeState.clear();
        previousEmitValueState.setCurrentNamespace(0L);
        previousEmitValueState.clear();
    }
}
