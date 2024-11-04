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

package org.apache.flink.runtime.metrics;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.metrics.Histogram;
import org.apache.flink.metrics.HistogramStatistics;
import org.apache.flink.util.clock.Clock;
import org.apache.flink.util.clock.SystemClock;

import java.io.Serializable;

/** A utility class to measure the process time by sampling. */
public class ProcessTimeHistogram implements Histogram {

    private static final int DEFAULT_WINDOW_SIZE = 60;
    private static final int DEFAULT_SAMPLE_INTERVAL = 10;
    private static final int MIN_RECORDS_TO_SKIP = 1;
    private static final int MAX_RECORDS_TO_SKIP = 1000;

    private final Clock clock;

    private final SampleArray samples;

    /** The time interval to take a sample. */
    private final int interval;

    /** The estimated number of records to skip before the next sampling. */
    private int recordsToSkip;

    /** The current number of skipped records. */
    private int recordsSkipped;

    /** The instant at which the current sampling starts. */
    private long startNanos;

    public ProcessTimeHistogram() {
        this(DEFAULT_WINDOW_SIZE, DEFAULT_SAMPLE_INTERVAL);
    }

    public ProcessTimeHistogram(int windowSize, int interval) {
        this(SystemClock.getInstance(), windowSize, interval);
    }

    public ProcessTimeHistogram(Clock clock, int windowSize, int interval) {
        this.clock = clock;
        this.samples = new SampleArray(windowSize);
        this.interval = interval;
        this.recordsToSkip = MIN_RECORDS_TO_SKIP;
        this.recordsSkipped = 0;
    }

    public synchronized void markStart() {
        recordsSkipped++;
        if (recordsSkipped == recordsToSkip) {
            startNanos = clock.relativeTimeNanos();
        }
    }

    public synchronized void markEnd() {
        if (recordsSkipped == recordsToSkip) {
            long duration = clock.relativeTimeNanos() - startNanos;
            samples.add((double) duration / Time.NANOS_PER_MILLISECOND);

            // Re-evaluate the number of records to skip.
            double avgDuration = samples.getAvg();
            recordsToSkip =
                    avgDuration == 0
                            ? MAX_RECORDS_TO_SKIP
                            : Math.min(
                                    MAX_RECORDS_TO_SKIP,
                                    Math.max(
                                            MIN_RECORDS_TO_SKIP,
                                            (int)
                                                    Math.ceil(
                                                            interval
                                                                    * Time.NANOS_PER_MILLISECOND
                                                                    / avgDuration)));
            recordsSkipped = 0;
        }
    }

    @Override
    public synchronized void update(long value) {
        throw new UnsupportedOperationException();
    }

    @Override
    public synchronized long getCount() {
        return samples.getCount();
    }

    @Override
    public synchronized HistogramStatistics getStatistics() {
        return new DescriptiveStatisticsHistogramStatistics(samples.toArray());
    }

    private static class SampleArray implements Serializable {
        private static final long serialVersionUID = 1L;

        private final double[] values;

        private int index;

        private boolean full;

        private double sum;

        SampleArray(int size) {
            this.values = new double[size];
            this.index = 0;
            this.full = false;
            this.sum = 0;
        }

        int getCount() {
            return full ? values.length : index;
        }

        double getAvg() {
            if (full) {
                return sum / values.length;
            } else {
                if (index == 0) {
                    return 0.0d;
                } else {
                    return sum / index;
                }
            }
        }

        double[] toArray() {
            int size = getCount();
            double[] result = new double[size];
            System.arraycopy(values, 0, result, 0, size);
            return result;
        }

        void add(double value) {
            if (full) {
                sum -= values[index];
            }

            values[index] = value;
            sum += value;

            index++;
            if (index == values.length) {
                full = true;
                index = 0;
            }
        }
    }
}
