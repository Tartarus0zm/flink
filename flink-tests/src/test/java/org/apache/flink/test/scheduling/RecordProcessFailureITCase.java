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

package org.apache.flink.test.scheduling;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.metrics.groups.TaskMetricGroup;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.runtime.testutils.InMemoryReporter;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.test.util.MiniClusterWithClientResource;

import org.junit.ClassRule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.flink.metrics.testutils.MetricAssertions.assertThatCounter;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;

/** Test for records process failure. */
@RunWith(Parameterized.class)
public class RecordProcessFailureITCase {

    private static final InMemoryReporter reporter = InMemoryReporter.createWithRetainedMetrics();
    private static final int TOTAL_RECORDS = 3000;
    private static final long FAILED_RECORDS = TOTAL_RECORDS / 20; // 5% records will fail
    private static final int PARALLELISM = 1;
    private static final int NUM_TASK_MANAGERS = 1;
    private static final int SLOTS_PER_TASK_MANAGER = 1;

    @ClassRule
    public static final MiniClusterWithClientResource MINI_CLUSTER_WITH_CLIENT_RESOURCE =
            new MiniClusterWithClientResource(
                    new MiniClusterResourceConfiguration.Builder()
                            .setConfiguration(reporter.addToConfiguration(new Configuration()))
                            .setNumberTaskManagers(NUM_TASK_MANAGERS)
                            .setNumberSlotsPerTaskManager(SLOTS_PER_TASK_MANAGER)
                            .build());

    private final boolean ignoreRecordsProcessingFailure;
    private final boolean failureOnSink;

    public RecordProcessFailureITCase(
            boolean ignoreRecordsProcessingFailure, boolean failureOnSink) {
        this.ignoreRecordsProcessingFailure = ignoreRecordsProcessingFailure;
        this.failureOnSink = failureOnSink;
    }

    @Parameterized.Parameters(name = "ignoreRecordsProcessingFailure = {0}, failureOnSink = {1}")
    public static Object[][] data() {
        return new Object[][] {
            {true, true},
            {true, false},
            {false, true},
            {false, false}
        };
    }

    @Test
    public void testRecordsProcessFailureOnChainOutput() throws Exception {
        testRecordsProcessFailureInternal(false);
    }

    @Test
    public void testRecordsProcessFailureOnNetworkInput() throws Exception {
        testRecordsProcessFailureInternal(true);
    }

    private void testRecordsProcessFailureInternal(boolean failureOnNetworkInput) throws Exception {
        final MiniCluster miniCluster = MINI_CLUSTER_WITH_CLIENT_RESOURCE.getMiniCluster();
        FailingCollectionSink.clearExpectedResult();

        Configuration conf = new Configuration();
        conf.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        conf.set(PipelineOptions.IGNORE_RECORDS_PROCESS_FAILURE, ignoreRecordsProcessingFailure);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(PARALLELISM);
        env.configure(conf);
        if (failureOnNetworkInput) {
            // disable operator chaining to ensure the failure happens on network input
            env.disableOperatorChaining();
        }

        AtomicLong failedRecordsCounter = new AtomicLong(FAILED_RECORDS);

        List<Long> expectedResults = new ArrayList<>();
        for (long i = FAILED_RECORDS; i < TOTAL_RECORDS; i++) {
            expectedResults.add(i);
        }

        MapFunction<Long, Long> mapFunction;
        if (failureOnSink) {
            FailingCollectionSink.initializeFailedRecordsNumber(FAILED_RECORDS);
            mapFunction = value -> value;
        } else {
            FailingCollectionSink.initializeFailedRecordsNumber(0);
            mapFunction =
                    value -> {
                        if (failedRecordsCounter.getAndDecrement() > 0) {
                            throw new RuntimeException("Expected exception.");
                        }
                        return value;
                    };
        }

        env.fromSource(
                        new DataGeneratorSource<>(
                                value -> value,
                                TOTAL_RECORDS,
                                RateLimiterStrategy.perSecond(100),
                                Types.LONG),
                        WatermarkStrategy.noWatermarks(),
                        "Data Generator")
                .map(mapFunction)
                .addSink(new FailingCollectionSink());
        JobGraph jobGraph = env.getStreamGraph().getJobGraph();

        miniCluster.submitJob(jobGraph).get();

        if (!ignoreRecordsProcessingFailure) {
            assertThatNoException()
                    .isThrownBy(
                            () ->
                                    CommonTestUtils.waitUntilCondition(
                                            () ->
                                                    miniCluster
                                                                    .getJobStatus(
                                                                            jobGraph.getJobID())
                                                                    .join()
                                                            == JobStatus.FAILED,
                                            1000L,
                                            60));
        } else {
            CommonTestUtils.waitUntilCondition(
                    () ->
                            miniCluster.getJobStatus(jobGraph.getJobID()).join()
                                    == JobStatus.FINISHED);
            assertRecordsProcessMetrics(
                    jobGraph.getJobID(), reporter, failureOnSink ? "Sink" : "Map");
            assertThat(FailingCollectionSink.getActualResult()).isEqualTo(expectedResults);
        }
    }

    private void assertRecordsProcessMetrics(
            JobID jobId, InMemoryReporter reporter, String taskName) {
        List<TaskMetricGroup> groups = reporter.findTaskMetricGroups(jobId, taskName);

        assertThat(groups).hasSize(PARALLELISM);
        assertThatCounter(
                        groups.iterator().next().getIOMetricGroup().getNumDroppedRecordsOnFailure())
                .isEqualTo(FAILED_RECORDS);
    }

    static class FailingCollectionSink implements SinkFunction<Long> {

        private static final long serialVersionUID = 1L;

        private static final List<Long> expectedResult = new ArrayList<>();

        private static AtomicLong failedRecordsNumber;

        public static void initializeFailedRecordsNumber(long number) {
            failedRecordsNumber = new AtomicLong(number);
        }

        public static void clearExpectedResult() {
            expectedResult.clear();
        }

        public static List<Long> getActualResult() {
            return expectedResult;
        }

        @Override
        public void invoke(Long value, Context context) throws Exception {
            if (failedRecordsNumber.get() > 0) {
                failedRecordsNumber.decrementAndGet();
                throw new RuntimeException("Expected exception.");
            }
            expectedResult.add(value);
        }
    }
}
