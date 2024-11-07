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
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.connector.source.mocks.MockSource;
import org.apache.flink.api.connector.source.mocks.MockSourceSplit;
import org.apache.flink.configuration.BlobServerOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.HeartbeatManagerOptions;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.blocklist.DefaultBlocklistHandler;
import org.apache.flink.runtime.checkpoint.StandaloneCheckpointRecoveryFactory;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionGraphTestUtils;
import org.apache.flink.runtime.executiongraph.TestingComponentMainThreadExecutor;
import org.apache.flink.runtime.executiongraph.failover.FixedDelayRestartBackoffTimeStrategy;
import org.apache.flink.runtime.heartbeat.HeartbeatServices;
import org.apache.flink.runtime.heartbeat.HeartbeatServicesImpl;
import org.apache.flink.runtime.highavailability.TestingHighAvailabilityServices;
import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobmaster.JobMaster;
import org.apache.flink.runtime.jobmaster.JobMasterGateway;
import org.apache.flink.runtime.jobmaster.TaskManagerRegistrationInformation;
import org.apache.flink.runtime.jobmaster.event.FileSystemJobEventStore;
import org.apache.flink.runtime.jobmaster.event.JobEventManager;
import org.apache.flink.runtime.jobmaster.event.JobEventStore;
import org.apache.flink.runtime.jobmaster.utils.JobMasterBuilder;
import org.apache.flink.runtime.jobmaster.utils.TestingJobMasterGateway;
import org.apache.flink.runtime.jobmaster.utils.TestingJobMasterGatewayBuilder;
import org.apache.flink.runtime.leaderretrieval.SettableLeaderRetrievalService;
import org.apache.flink.runtime.rpc.TestingRpcService;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.shuffle.JobShuffleContextImpl;
import org.apache.flink.runtime.shuffle.NettyShuffleDescriptor;
import org.apache.flink.runtime.shuffle.NettyShuffleMaster;
import org.apache.flink.runtime.shuffle.ShuffleMaster;
import org.apache.flink.runtime.source.coordinator.SourceCoordinatorProvider;
import org.apache.flink.runtime.taskexecutor.TaskExecutionInfo;
import org.apache.flink.runtime.taskexecutor.TaskExecutorGateway;
import org.apache.flink.runtime.taskexecutor.TestingTaskExecutorGateway;
import org.apache.flink.runtime.taskexecutor.TestingTaskExecutorGatewayBuilder;
import org.apache.flink.runtime.taskexecutor.slot.SlotOffer;
import org.apache.flink.runtime.taskmanager.LocalUnresolvedTaskManagerLocation;
import org.apache.flink.runtime.taskmanager.UnresolvedTaskManagerLocation;
import org.apache.flink.runtime.testtasks.NoOpInvokable;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.testutils.executor.TestExecutorExtension;
import org.apache.flink.testutils.junit.utils.TempDirUtils;
import org.apache.flink.util.SerializedValue;
import org.apache.flink.util.concurrent.FutureUtils;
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
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.flink.api.connector.source.Boundedness.CONTINUOUS_UNBOUNDED;
import static org.apache.flink.runtime.executiongraph.ExecutionGraphTestUtils.createExecutionAttemptId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for streaming job recovery. */
public class StreamingJobRecoveryTest {
    private final Duration previousWorkerRecoveryTimeout = Duration.ofSeconds(10);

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

    private static final long fastHeartbeatInterval = 1L;
    private static final long fastHeartbeatTimeout = 10L;

    private static final long heartbeatInterval = 1000L;
    private static final long heartbeatTimeout = 5_000_000L;
    private static final Time testingTimeout = Time.seconds(10L);

    private static TestingRpcService rpcService;

    private static HeartbeatServices fastHeartbeatServices;

    private static HeartbeatServices heartbeatServices;

    private SourceCoordinatorProvider<MockSourceSplit> provider;
    private FileSystemJobEventStore jobEventStore;

    private byte[] serializedJobGraph;
    private Configuration configuration;
    private TestingHighAvailabilityServices haServices;
    private SettableLeaderRetrievalService rmLeaderRetrievalService;

    @BeforeEach
    void setUp() throws IOException {
        configuration = new Configuration();
        final Path rootPath = new Path(TempDirUtils.newFolder(temporaryFolder).getAbsolutePath());
        delayedExecutor = new ScheduledExecutorServiceAdapter(EXECUTOR_RESOURCE.getExecutor());
        jobEventStore = new FileSystemJobEventStore(rootPath, configuration);
        provider =
                new SourceCoordinatorProvider<>(
                        "DefaultSchedulerTest",
                        OPERATOR_ID,
                        new MockSource(CONTINUOUS_UNBOUNDED, NUM_SPLITS),
                        1,
                        WatermarkAlignmentParams.WATERMARK_ALIGNMENT_DISABLED,
                        null);

        this.serializedJobGraph = serializeJobGraph(createDefaultJobGraph());
        rpcService = new TestingRpcService();

        fastHeartbeatServices =
                new HeartbeatServicesImpl(
                        fastHeartbeatInterval,
                        fastHeartbeatTimeout,
                        HeartbeatManagerOptions.FAILED_RPC_DETECTION_DISABLED);
        heartbeatServices = new HeartbeatServicesImpl(heartbeatInterval, heartbeatTimeout, 1);
        haServices = new TestingHighAvailabilityServices();

        rmLeaderRetrievalService = new SettableLeaderRetrievalService(null, null);
        haServices.setResourceManagerLeaderRetriever(rmLeaderRetrievalService);

        haServices.setCheckpointRecoveryFactory(new StandaloneCheckpointRecoveryFactory());

        configuration.setString(
                BlobServerOptions.STORAGE_DIRECTORY,
                Files.createTempDirectory(temporaryFolder, UUID.randomUUID().toString())
                        .toString());
        configuration.set(ExecutionOptions.JOB_RECOVERY_ENABLED, true);
        configuration.set(
                ExecutionOptions.JOB_RECOVERY_PREVIOUS_WORKER_RECOVERY_TIMEOUT,
                previousWorkerRecoveryTimeout);
        configuration.set(HighAvailabilityOptions.HA_STORAGE_PATH, rootPath.getPath());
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

    @Test
    void testGetTaskExecutionInfo() throws Exception {
        JobVertex sender =
                ExecutionGraphTestUtils.createJobVertex("Sender", 2, NoOpInvokable.class);
        IntermediateDataSetID dataSetID = new IntermediateDataSetID();
        sender.getOrCreateResultDataSet(dataSetID, ResultPartitionType.PIPELINED);

        JobVertex receiver =
                ExecutionGraphTestUtils.createJobVertex("Receiver", 2, NoOpInvokable.class);
        receiver.connectNewDataSetAsInput(
                sender,
                DistributionPattern.ALL_TO_ALL,
                ResultPartitionType.PIPELINED,
                dataSetID,
                false);

        final JobGraph jobGraph = JobGraphTestUtils.streamingJobGraph(sender, receiver);

        try (final JobMaster jobMaster =
                new JobMasterBuilder(jobGraph, rpcService)
                        .withConfiguration(configuration)
                        .withHighAvailabilityServices(haServices)
                        .withHeartbeatServices(heartbeatServices)
                        .withBlocklistHandlerFactory(new DefaultBlocklistHandler.Factory())
                        .createJobMaster()) {

            jobMaster.start();

            final JobMasterGateway jobMasterGateway =
                    jobMaster.getSelfGateway(JobMasterGateway.class);

            final SlotOffer slotOffer1 = new SlotOffer(new AllocationID(), 0, ResourceProfile.ANY);
            final ExecutionVertexID executionVertexId1 = new ExecutionVertexID(sender.getID(), 0);
            Collection<TaskExecutionInfo> taskExecutionInfo1 =
                    Collections.singletonList(
                            new TaskExecutionInfo(
                                    new ResourceID("tm1"),
                                    ExecutionState.RUNNING,
                                    System.currentTimeMillis(),
                                    createExecutionAttemptId(executionVertexId1, 0),
                                    slotOffer1,
                                    null,
                                    null,
                                    null,
                                    Collections.emptyMap()));

            final SlotOffer slotOffer2 = new SlotOffer(new AllocationID(), 1, ResourceProfile.ANY);
            final ExecutionVertexID executionVertexId2 = new ExecutionVertexID(sender.getID(), 1);
            Collection<TaskExecutionInfo> taskExecutionInfo2 =
                    Collections.singletonList(
                            new TaskExecutionInfo(
                                    new ResourceID("tm2"),
                                    ExecutionState.RUNNING,
                                    System.currentTimeMillis(),
                                    createExecutionAttemptId(executionVertexId2, 0),
                                    slotOffer2,
                                    null,
                                    null,
                                    null,
                                    Collections.emptyMap()));

            final SlotOffer slotOffer3 = new SlotOffer(new AllocationID(), 2, ResourceProfile.ANY);
            final ExecutionVertexID executionVertexId3 = new ExecutionVertexID(receiver.getID(), 0);
            Collection<TaskExecutionInfo> taskExecutionInfo3 =
                    Collections.singletonList(
                            new TaskExecutionInfo(
                                    new ResourceID("tm3"),
                                    ExecutionState.RUNNING,
                                    System.currentTimeMillis(),
                                    createExecutionAttemptId(executionVertexId3, 0),
                                    slotOffer3,
                                    null,
                                    null,
                                    null,
                                    Collections.emptyMap()));

            // start fetch tasks on already registered tm1
            final TestingTaskExecutorGateway taskExecutorGateway1 =
                    new TestingTaskExecutorGatewayBuilder()
                            .setRequestTaskExecutionInfoFunction(
                                    ignored ->
                                            CompletableFuture.completedFuture(taskExecutionInfo1))
                            .setAddress("tm1")
                            .createTestingTaskExecutorGateway();

            registerSlotsAtJobMaster(
                    1,
                    jobMasterGateway,
                    jobGraph.getJobID(),
                    taskExecutorGateway1,
                    new LocalUnresolvedTaskManagerLocation());

            FutureUtils.waitForAll(jobMaster.startFetchTaskExecutionInfoOnTaskManager())
                    .thenAccept(
                            ignored ->
                                    verifyTaskExecutionInfo(
                                            jobMaster.getTaskExecutionInfoOnTaskManagers(),
                                            taskExecutionInfo1));

            // then register tm2
            TestingTaskExecutorGateway taskExecutorGateway2 =
                    new TestingTaskExecutorGatewayBuilder()
                            .setRequestTaskExecutionInfoFunction(
                                    ignored ->
                                            CompletableFuture.completedFuture(taskExecutionInfo2))
                            .setAddress("tm2")
                            .createTestingTaskExecutorGateway();
            registerSlotsAtJobMaster(
                    1,
                    jobMasterGateway,
                    jobGraph.getJobID(),
                    taskExecutorGateway2,
                    new LocalUnresolvedTaskManagerLocation());
            Thread.sleep(10000);

            Collection<TaskExecutionInfo> expectedTaskExecutionInfos =
                    new ArrayList<>(taskExecutionInfo1);
            expectedTaskExecutionInfos.addAll(taskExecutionInfo2);
            verifyTaskExecutionInfo(
                    jobMaster.getTaskExecutionInfoOnTaskManagers(), expectedTaskExecutionInfos);

            // test all expected tasks reported within timeout
            TestingTaskExecutorGateway taskExecutorGateway3 =
                    new TestingTaskExecutorGatewayBuilder()
                            .setRequestTaskExecutionInfoFunction(
                                    ignored ->
                                            CompletableFuture.completedFuture(taskExecutionInfo3))
                            .setAddress("tm3")
                            .createTestingTaskExecutorGateway();
            registerSlotsAtJobMaster(
                    1,
                    jobMasterGateway,
                    jobGraph.getJobID(),
                    taskExecutorGateway3,
                    new LocalUnresolvedTaskManagerLocation());

            Set<ExecutionVertexID> expectedTasks = new HashSet<>();
            expectedTasks.add(executionVertexId1);
            expectedTasks.add(executionVertexId2);
            expectedTasks.add(executionVertexId3);
            CompletableFuture<Collection<TaskExecutionInfo>> future =
                    jobMasterGateway.getTasksInfo(previousWorkerRecoveryTimeout, expectedTasks);

            expectedTaskExecutionInfos = new ArrayList<>(taskExecutionInfo1);
            expectedTaskExecutionInfos.addAll(taskExecutionInfo2);
            expectedTaskExecutionInfos.addAll(taskExecutionInfo3);

            assertThat(future).succeedsWithin(previousWorkerRecoveryTimeout);

            verifyTaskExecutionInfo(
                    future.get().stream()
                            .collect(
                                    Collectors.toMap(
                                            taskExecutionInfo ->
                                                    taskExecutionInfo
                                                            .getExecutionAttemptID()
                                                            .getExecutionVertexId(),
                                            taskExecutionInfo -> taskExecutionInfo)),
                    expectedTaskExecutionInfos);

            // after tasks fetching finished and then register tm4
            CompletableFuture<Collection<TaskExecutionInfo>> requestFuture =
                    new CompletableFuture<>();
            TestingTaskExecutorGateway taskExecutorGateway4 =
                    new TestingTaskExecutorGatewayBuilder()
                            .setRequestTaskExecutionInfoFunction(
                                    ignored -> {
                                        requestFuture.complete(null);
                                        return requestFuture;
                                    })
                            .setAddress("tm4")
                            .createTestingTaskExecutorGateway();

            registerSlotsAtJobMaster(
                    1,
                    jobMasterGateway,
                    jobGraph.getJobID(),
                    taskExecutorGateway4,
                    new LocalUnresolvedTaskManagerLocation());

            assertThatThrownBy(
                            () ->
                                    requestFuture.get(
                                            previousWorkerRecoveryTimeout.toMillis(),
                                            TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);
        }
    }

    private static void verifyTaskExecutionInfo(
            Map<ExecutionVertexID, TaskExecutionInfo> actualMap,
            Collection<TaskExecutionInfo> expectedTaskExecutionInfos) {

        Map<ExecutionVertexID, TaskExecutionInfo> expectedMap =
                expectedTaskExecutionInfos.stream()
                        .collect(
                                Collectors.toMap(
                                        taskExecutionInfo ->
                                                taskExecutionInfo
                                                        .getExecutionAttemptID()
                                                        .getExecutionVertexId(),
                                        taskExecutionInfo -> taskExecutionInfo));

        assertThat(actualMap.size()).isEqualTo(expectedMap.size());

        actualMap.forEach(
                (k, v) -> {
                    TaskExecutionInfo taskExecutionInfo = expectedMap.get(k);

                    assertThat(taskExecutionInfo).isNotNull();
                    assertThat(taskExecutionInfo.equals(v));
                });
    }

    private Collection<SlotOffer> registerSlotsAtJobMaster(
            int numberSlots,
            JobMasterGateway jobMasterGateway,
            JobID jobId,
            TaskExecutorGateway taskExecutorGateway,
            UnresolvedTaskManagerLocation unresolvedTaskManagerLocation)
            throws ExecutionException, InterruptedException {
        rpcService.registerGateway(taskExecutorGateway.getAddress(), taskExecutorGateway);

        jobMasterGateway
                .registerTaskManager(
                        jobId,
                        TaskManagerRegistrationInformation.create(
                                taskExecutorGateway.getAddress(),
                                unresolvedTaskManagerLocation,
                                TestingUtils.zeroUUID()),
                        testingTimeout)
                .get();

        Collection<SlotOffer> slotOffers =
                IntStream.range(0, numberSlots)
                        .mapToObj(
                                index ->
                                        new SlotOffer(
                                                new AllocationID(), index, ResourceProfile.ANY))
                        .collect(Collectors.toList());

        return jobMasterGateway
                .offerSlots(
                        unresolvedTaskManagerLocation.getResourceID(), slotOffers, testingTimeout)
                .get();
    }

    private void runInMainThread(@Nonnull ThrowingRunnable<Throwable> throwingRunnable) {
        mainThreadExecutor.execute(throwingRunnable);
    }

    private DefaultScheduler createScheduler(
            final JobGraph jobGraph, final JobEventStore jobEventStore) throws Exception {

        final ShuffleMaster<NettyShuffleDescriptor> shuffleMaster =
                new NettyShuffleMaster(configuration);
        TestingJobMasterGateway jobMasterGateway = new TestingJobMasterGatewayBuilder().build();
        shuffleMaster.registerJob(new JobShuffleContextImpl(jobGraph.getJobID(), jobMasterGateway));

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
                        .setJobMasterConfiguration(configuration)
                        .setDelayExecutor(delayedExecutor)
                        .setJobRecoveryHandler(
                                new DefaultJobRecoveryHandler(
                                        new JobEventManager(jobEventStore), configuration));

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
