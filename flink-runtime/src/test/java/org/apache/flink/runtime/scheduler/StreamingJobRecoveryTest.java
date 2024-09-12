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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.eventtime.WatermarkAlignmentParams;
import org.apache.flink.api.connector.source.mocks.MockSource;
import org.apache.flink.api.connector.source.mocks.MockSourceSplit;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionGraphTestUtils;
import org.apache.flink.runtime.executiongraph.TestingComponentMainThreadExecutor;
import org.apache.flink.runtime.executiongraph.failover.FixedDelayRestartBackoffTimeStrategy;
import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobmaster.event.FileSystemJobEventStore;
import org.apache.flink.runtime.jobmaster.event.JobEventManager;
import org.apache.flink.runtime.jobmaster.event.JobEventStore;
import org.apache.flink.runtime.jobmaster.utils.TestingJobMasterGateway;
import org.apache.flink.runtime.jobmaster.utils.TestingJobMasterGatewayBuilder;
import org.apache.flink.runtime.shuffle.JobShuffleContextImpl;
import org.apache.flink.runtime.shuffle.NettyShuffleDescriptor;
import org.apache.flink.runtime.shuffle.NettyShuffleMaster;
import org.apache.flink.runtime.shuffle.ShuffleMaster;
import org.apache.flink.runtime.source.coordinator.SourceCoordinatorProvider;
import org.apache.flink.runtime.testtasks.NoOpInvokable;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.testutils.executor.TestExecutorExtension;
import org.apache.flink.testutils.junit.utils.TempDirUtils;
import org.apache.flink.util.SerializedValue;
import org.apache.flink.util.concurrent.ScheduledExecutor;
import org.apache.flink.util.concurrent.ScheduledExecutorServiceAdapter;
import org.apache.flink.util.function.ThrowingRunnable;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nonnull;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;

import static org.apache.flink.api.connector.source.Boundedness.CONTINUOUS_UNBOUNDED;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for streaming job recovery. */
public class StreamingJobRecoveryTest {
    private final Duration previousWorkerRecoveryTimeout = Duration.ofSeconds(1);

    @TempDir private java.nio.file.Path temporaryFolder;

    @RegisterExtension
    static final TestExecutorExtension<ScheduledExecutorService> EXECUTOR_RESOURCE =
            TestingUtils.defaultExecutorExtension();

    @RegisterExtension
    static final TestingComponentMainThreadExecutor.Extension MAIN_EXECUTOR_RESOURCE =
            new TestingComponentMainThreadExecutor.Extension();

    private final TestingComponentMainThreadExecutor mainThreadExecutor =
            MAIN_EXECUTOR_RESOURCE.getComponentMainThreadTestExecutor();

    private ScheduledExecutor delayedExecutor =
            new ScheduledExecutorServiceAdapter(EXECUTOR_RESOURCE.getExecutor());

    private static final OperatorID OPERATOR_ID = new OperatorID(1234L, 5678L);
    private static final int NUM_SPLITS = 10;
    private static final int SOURCE_PARALLELISM = 5;
    private static final int MIDDLE_PARALLELISM = 5;
    private static final JobVertexID SOURCE_ID = new JobVertexID();
    private static final JobVertexID MIDDLE_ID = new JobVertexID();
    private static final JobVertexID SINK_ID = new JobVertexID();
    private static final JobID JOB_ID = new JobID();

    private SourceCoordinatorProvider<MockSourceSplit> provider;
    private FileSystemJobEventStore jobEventStore;

    private byte[] serializedJobGraph;

    @BeforeEach
    void setUp() throws IOException {
        final Path rootPath = new Path(TempDirUtils.newFolder(temporaryFolder).getAbsolutePath());
        delayedExecutor = new ScheduledExecutorServiceAdapter(EXECUTOR_RESOURCE.getExecutor());
        jobEventStore = new FileSystemJobEventStore(rootPath, new Configuration());
        provider =
                new SourceCoordinatorProvider<>(
                        "DefaultSchedulerTest",
                        OPERATOR_ID,
                        new MockSource(CONTINUOUS_UNBOUNDED, NUM_SPLITS),
                        1,
                        WatermarkAlignmentParams.WATERMARK_ALIGNMENT_DISABLED,
                        null);

        this.serializedJobGraph = serializeJobGraph(createDefaultJobGraph());
    }

    @Test
    void testEmptyEvent() throws Exception {
        DefaultScheduler scheduler =
                createScheduler(deserializeJobGraph(serializedJobGraph), jobEventStore);

        ExecutionGraph eg = scheduler.getExecutionGraph();

        runInMainThread(scheduler::startScheduling);
        runInMainThread(() -> ExecutionGraphTestUtils.switchAllVerticesToRunning(eg));

        scheduler.operateIfAllTasksRunningOrFinished();

        // startScheduling and the empty event file is created
        assertThat(jobEventStore.readEmptyEvent(DefaultJobRecoveryHandler.ALL_TASKS_RUNNING))
                .isTrue();

        // Job going to unrecoverable status, the scheduling status file will be removed
        scheduler.onJobRunIntoUnRecoverable();

        assertThat(jobEventStore.readEmptyEvent(DefaultJobRecoveryHandler.ALL_TASKS_RUNNING))
                .isFalse();
    }

    private void runInMainThread(@Nonnull ThrowingRunnable<Throwable> throwingRunnable) {
        mainThreadExecutor.execute(throwingRunnable);
    }

    private DefaultScheduler createScheduler(
            final JobGraph jobGraph, final JobEventStore jobEventStore) throws Exception {

        final ShuffleMaster<NettyShuffleDescriptor> shuffleMaster =
                new NettyShuffleMaster(new Configuration());
        TestingJobMasterGateway jobMasterGateway = new TestingJobMasterGatewayBuilder().build();
        shuffleMaster.registerJob(new JobShuffleContextImpl(jobGraph.getJobID(), jobMasterGateway));

        Configuration jobMasterConfig = new Configuration();
        jobMasterConfig.set(ExecutionOptions.JOB_RECOVERY_ENABLED, true);
        jobMasterConfig.set(
                ExecutionOptions.JOB_RECOVERY_PREVIOUS_WORKER_RECOVERY_TIMEOUT,
                previousWorkerRecoveryTimeout);

        DefaultSchedulerBuilder schedulerBuilder =
                new DefaultSchedulerBuilder(
                                jobGraph,
                                mainThreadExecutor.getMainThreadExecutor(),
                                EXECUTOR_RESOURCE.getExecutor())
                        .setRestartBackoffTimeStrategy(
                                new FixedDelayRestartBackoffTimeStrategy
                                                .FixedDelayRestartBackoffTimeStrategyFactory(10, 0)
                                        .create())
                        .setShuffleMaster(shuffleMaster)
                        .setJobMasterConfiguration(jobMasterConfig)
                        .setDelayExecutor(delayedExecutor)
                        .setJobRecoveryHandler(
                                new DefaultJobRecoveryHandler(
                                        new JobEventManager(jobEventStore), jobMasterConfig));

        return schedulerBuilder.build();
    }

    private JobGraph deserializeJobGraph(final byte[] serializedJobGraph) throws Exception {
        ByteArrayInputStream byteArrayInputStream = new ByteArrayInputStream(serializedJobGraph);
        ObjectInputStream ois = new ObjectInputStream(byteArrayInputStream);
        return (JobGraph) ois.readObject();
    }

    private byte[] serializeJobGraph(final JobGraph jobGraph) throws IOException {
        ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
        ObjectOutputStream oss = new ObjectOutputStream(byteArrayOutputStream);
        oss.writeObject(jobGraph);
        return byteArrayOutputStream.toByteArray();
    }

    /**
     * Create job vertices and connect them as the following JobGraph:
     *
     * <pre>
     *  	source -|-> middle -|-> sink
     * </pre>
     *
     * <p>Parallelism of source and middle is 5.
     *
     * <p>Edge (source --> middle) is BLOCKING and POINTWISE. Edge (middle --> sink) is BLOCKING and
     * ALL_TO_ALL.
     *
     * <p>Source has an operator coordinator.
     */
    private JobGraph createDefaultJobGraph() throws IOException {
        List<JobVertex> jobVertices = new ArrayList<>();

        final JobVertex source = new JobVertex("source", SOURCE_ID);
        source.setInvokableClass(NoOpInvokable.class);
        source.addOperatorCoordinator(new SerializedValue<>(provider));
        source.setParallelism(SOURCE_PARALLELISM);
        jobVertices.add(source);

        final JobVertex middle = new JobVertex("middle", MIDDLE_ID);
        middle.setInvokableClass(NoOpInvokable.class);
        middle.setParallelism(MIDDLE_PARALLELISM);
        jobVertices.add(middle);

        final JobVertex sink = new JobVertex("sink", SINK_ID);
        sink.setInvokableClass(NoOpInvokable.class);
        jobVertices.add(sink);

        middle.connectNewDataSetAsInput(
                source, DistributionPattern.POINTWISE, ResultPartitionType.PIPELINED);
        sink.connectNewDataSetAsInput(
                middle, DistributionPattern.ALL_TO_ALL, ResultPartitionType.PIPELINED);

        return new JobGraph(JOB_ID, "TestJob", jobVertices.toArray(new JobVertex[0]));
    }
}
