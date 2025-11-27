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

package org.apache.flink.table.planner.plan.logical;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonTypeName;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Objects;

import static org.apache.flink.table.runtime.operators.window.assigners.CumulativeWindowAssigner.getInfiniteCumulateWindowMaxSize;
import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.TimeUtils.formatWithHighestUnit;

/**
 * Logical representation of a cumulative window specification. This class is also reused for
 * infinite cumulative windows.
 */
@JsonTypeName("CumulativeWindow")
public class CumulativeWindowSpec implements WindowSpec {
    public static final String FIELD_NAME_MAX_SIZE = "maxSize";
    public static final String FIELD_NAME_STEP = "step";
    public static final String FIELD_NAME_OFFSET = "offset";
    public static final String FIELD_NAME_LATENESS = "lateness";

    @JsonProperty(FIELD_NAME_MAX_SIZE)
    private final Duration maxSize;

    @JsonProperty(FIELD_NAME_STEP)
    private final Duration step;

    @JsonProperty(FIELD_NAME_OFFSET)
    @JsonInclude(value = JsonInclude.Include.NON_NULL)
    @Nullable
    private final Duration offset;

    @JsonProperty(FIELD_NAME_LATENESS)
    @JsonInclude(value = JsonInclude.Include.NON_NULL)
    @Nullable
    private final Duration lateness;

    @JsonCreator
    public CumulativeWindowSpec(
            @JsonProperty(FIELD_NAME_MAX_SIZE) Duration maxSize,
            @JsonProperty(FIELD_NAME_STEP) Duration step,
            @JsonProperty(FIELD_NAME_OFFSET) @Nullable Duration offset,
            @JsonProperty(FIELD_NAME_LATENESS) @Nullable Duration lateness) {
        this.maxSize = checkNotNull(maxSize);
        this.step = checkNotNull(step);
        this.offset = offset;
        this.lateness = lateness;
    }

    @Override
    public String toSummaryString(String windowing) {
        if (isInfinite()) {
            return getInfiniteWindowSummaryString(windowing);
        } else {
            return getCumulateWindowSummaryString(windowing);
        }
    }

    private String getInfiniteWindowSummaryString(String windowing) {
        if (offset == null) {
            return String.format(
                    "INFINITE_CUMULATE(%s, step=[%s])", windowing, formatWithHighestUnit(step));
        } else {
            return String.format(
                    "INFINITE_CUMULATE(%s, step=[%s], offset=[%s])",
                    windowing, formatWithHighestUnit(step), formatWithHighestUnit(offset));
        }
    }

    private String getCumulateWindowSummaryString(String windowing) {
        if (offset == null) {
            return String.format(
                    "CUMULATE(%s, max_size=[%s], step=[%s])",
                    windowing, formatWithHighestUnit(maxSize), formatWithHighestUnit(step));
        } else {
            if (lateness == null) {
                return String.format(
                        "CUMULATE(%s, max_size=[%s], step=[%s], offset=[%s])",
                        windowing,
                        formatWithHighestUnit(maxSize),
                        formatWithHighestUnit(step),
                        formatWithHighestUnit(offset));
            } else {
                return String.format(
                        "CUMULATE(%s, max_size=[%s], step=[%s], offset=[%s], lateness=[%s])",
                        windowing,
                        formatWithHighestUnit(maxSize),
                        formatWithHighestUnit(step),
                        formatWithHighestUnit(offset),
                        formatWithHighestUnit(lateness));
            }
        }
    }

    public Duration getMaxSize() {
        return maxSize;
    }

    public Duration getStep() {
        return step;
    }

    public Duration getOffset() {
        return offset;
    }

    public Duration getLateness() {
        return lateness;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        CumulativeWindowSpec that = (CumulativeWindowSpec) o;
        return maxSize.equals(that.maxSize)
                && step.equals(that.step)
                && Objects.equals(offset, that.offset)
                && Objects.equals(lateness, that.lateness);
    }

    @Override
    public int hashCode() {
        return Objects.hash(CumulativeWindowSpec.class, maxSize, step, offset, lateness);
    }

    @Override
    public String toString() {
        if (isInfinite()) {
            return getInfiniteCumulateWindowString();
        } else {
            return getCumulateWindowString();
        }
    }

    private String getCumulateWindowString() {
        if (offset == null) {
            return String.format(
                    "CUMULATE(max_size=[%s], step=[%s])",
                    formatWithHighestUnit(maxSize), formatWithHighestUnit(step));
        } else {
            if (lateness == null) {
                return String.format(
                        "CUMULATE(max_size=[%s], step=[%s], offset=[%s])",
                        formatWithHighestUnit(maxSize),
                        formatWithHighestUnit(step),
                        formatWithHighestUnit(offset));
            } else {
                return String.format(
                        "CUMULATE(max_size=[%s], step=[%s], offset=[%s], lateness=[%s])",
                        formatWithHighestUnit(maxSize),
                        formatWithHighestUnit(step),
                        formatWithHighestUnit(offset),
                        formatWithHighestUnit(lateness));
            }
        }
    }

    private String getInfiniteCumulateWindowString() {
        if (offset == null) {
            return String.format("INFINITE_CUMULATE(step=[%s])", formatWithHighestUnit(step));
        } else {
            return String.format(
                    "INFINITE_CUMULATE(step=[%s], offset=[%s])",
                    formatWithHighestUnit(step), formatWithHighestUnit(offset));
        }
    }

    private boolean isInfinite() {
        return maxSize.equals(getInfiniteCumulateWindowMaxSize(step.toMillis()));
    }
}
