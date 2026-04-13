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
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonTypeName;

import javax.annotation.Nullable;

import java.time.Duration;

import static org.apache.flink.util.TimeUtils.formatWithHighestUnit;

/**
 * Window spec for HOP_EMIT windows. Extends HoppingWindowSpec with idle-key detection and
 * cross-window deduplication capabilities.
 */
@JsonTypeName("HopEmitWindow")
public class HopEmitWindowSpec extends HoppingWindowSpec {

    @JsonCreator
    public HopEmitWindowSpec(
            @JsonProperty(FIELD_NAME_SIZE) Duration size,
            @JsonProperty(FIELD_NAME_SLIDE) Duration slide,
            @JsonProperty(FIELD_NAME_OFFSET) @Nullable Duration offset) {
        super(size, slide, offset);
    }

    @Override
    public String toSummaryString(String windowing) {
        if (getOffset() == null) {
            return String.format(
                    "HOP_EMIT(%s, size=[%s], slide=[%s])",
                    windowing, formatWithHighestUnit(getSize()), formatWithHighestUnit(getSlide()));
        } else {
            return String.format(
                    "HOP_EMIT(%s, size=[%s], slide=[%s], offset=[%s])",
                    windowing,
                    formatWithHighestUnit(getSize()),
                    formatWithHighestUnit(getSlide()),
                    formatWithHighestUnit(getOffset()));
        }
    }

    @Override
    public String toString() {
        if (getOffset() == null) {
            return String.format(
                    "HOP_EMIT(size=[%s], slide=[%s])",
                    formatWithHighestUnit(getSize()), formatWithHighestUnit(getSlide()));
        } else {
            return String.format(
                    "HOP_EMIT(size=[%s], slide=[%s], offset=[%s])",
                    formatWithHighestUnit(getSize()),
                    formatWithHighestUnit(getSlide()),
                    formatWithHighestUnit(getOffset()));
        }
    }
}
