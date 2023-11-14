/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.runtime.watermarkstatus;

/**
 * A {@link CombinedStatusWatermarkValve} combines the {@link StatusWatermarkValve}s of different
 * inputs into one combined watermark.
 */
public class CombinedStatusWatermarkValve {

    private final StatusWatermarkValve[] statusWatermarkValves;

    public CombinedStatusWatermarkValve(StatusWatermarkValve... statusWatermarkValves) {
        this.statusWatermarkValves = statusWatermarkValves;
    }

    public long getWatermarkDiff() {
        long minWatermark = Long.MAX_VALUE;
        long maxWatermark = Long.MIN_VALUE;

        for (StatusWatermarkValve statusWatermarkValve : statusWatermarkValves) {
            minWatermark = Math.min(minWatermark, statusWatermarkValve.getMinWatermark());
            maxWatermark = Math.max(maxWatermark, statusWatermarkValve.getMaxWatermark());
        }

        if (minWatermark == Long.MAX_VALUE || minWatermark == Long.MIN_VALUE) {
            return -1;
        } else {
            return maxWatermark - minWatermark;
        }
    }
}
