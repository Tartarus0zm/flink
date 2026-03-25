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

package org.apache.flink.runtime.jobmaster;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.time.Deadline;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.testutils.OneShotLatch;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Metric;
import org.apache.flink.metrics.MetricType;
import org.apache.flink.runtime.OperatorIDPair;
import org.apache.flink.runtime.checkpoint.CheckpointException;
import org.apache.flink.runtime.checkpoint.CheckpointFailureReason;
import org.apache.flink.runtime.checkpoint.CheckpointIDCounter;
import org.apache.flink.runtime.checkpoint.CompletedCheckpoint;
import org.apache.flink.runtime.checkpoint.CompletedCheckpointStore;
import org.apache.flink.runtime.checkpoint.DefaultCompletedCheckpointStore;
import org.apache.flink.runtime.checkpoint.DefaultCompletedCheckpointStoreUtils;
import org.apache.flink.runtime.checkpoint.FullyFinishedOperatorState;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.PendingCheckpoint;
import org.apache.flink.runtime.checkpoint.StandaloneCheckpointRecoveryFactory;
import org.apache.flink.runtime.checkpoint.TestingCheckpointIDCounter;
import org.apache.flink.runtime.checkpoint.TestingRetrievableStateStorageHelper;
import org.apache.flink.runtime.checkpoint.ZooKeeperCheckpointStoreUtil;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutorServiceAdapter;
import org.apache.flink.runtime.deployment.TaskDeploymentDescriptor;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.JobStatusListener;
import org.apache.flink.runtime.executiongraph.failover.TestRestartBackoffTimeStrategy;
import org.apache.flink.runtime.executiongraph.utils.SimpleAckingTaskManagerGateway;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphBuilder;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobgraph.RestoreMode;
import org.apache.flink.runtime.jobgraph.tasks.AbstractInvokable;
import org.apache.flink.runtime.jobmanager.JobGraphStore;
import org.apache.flink.runtime.jobmanager.JobGraphWriter;
import org.apache.flink.runtime.jobmanager.TestingJobGraphListener;
import org.apache.flink.runtime.jobmanager.ThrowingJobGraphWriter;
import org.apache.flink.runtime.jobmanager.scheduler.NoResourceAvailableException;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.jobmaster.factories.JobManagerJobMetricGroupFactory;
import org.apache.flink.runtime.jobmaster.factories.UnregisteredJobManagerJobMetricGroupFactory;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotProvider;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.groups.JobManagerJobMetricGroup;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.persistence.IntegerResourceVersion;
import org.apache.flink.runtime.scheduler.DefaultScheduler;
import org.apache.flink.runtime.scheduler.DefaultSchedulerBuilder;
import org.apache.flink.runtime.scheduler.SchedulerBase;
import org.apache.flink.runtime.scheduler.SchedulerNG;
import org.apache.flink.runtime.scheduler.SchedulerTestingUtils;
import org.apache.flink.runtime.scheduler.TestingPhysicalSlotProvider;
import org.apache.flink.runtime.state.SharedStateRegistry;
import org.apache.flink.runtime.state.SharedStateRegistryFactory;
import org.apache.flink.runtime.taskmanager.LocalTaskManagerLocation;
import org.apache.flink.runtime.taskmanager.TaskExecutionState;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.testutils.TestingJobGraphStore;
import org.apache.flink.runtime.update.JobUpdateActions;
import org.apache.flink.runtime.update.JobUpdateActionsAndStatus;
import org.apache.flink.runtime.update.JobUpdateOptions;
import org.apache.flink.runtime.update.JobUpdateRequestRejectionType;
import org.apache.flink.runtime.update.JobUpdateStatus;
import org.apache.flink.runtime.update.TaskManagerReservationInfo;
import org.apache.flink.runtime.update.action.JobConfigUpdateAction;
import org.apache.flink.runtime.update.action.JobGraphReplaceAction;
import org.apache.flink.runtime.update.action.JobRescaleAction;
import org.apache.flink.runtime.update.action.JobUpdateAction;
import org.apache.flink.runtime.update.action.JobVertexRescaleAction;
import org.apache.flink.runtime.util.ResourceCounter;
import org.apache.flink.runtime.util.ZooKeeperUtils;
import org.apache.flink.runtime.zookeeper.ZooKeeperStateHandleStore;
import org.apache.flink.runtime.zookeeper.ZooKeeperTestEnvironment;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.testutils.executor.TestExecutorResource;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.TestLogger;
import org.apache.flink.util.concurrent.Executors;
import org.apache.flink.util.concurrent.ManuallyTriggeredScheduledExecutor;

import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static java.util.Collections.emptyList;
import static org.apache.flink.configuration.CheckpointingOptions.LOCAL_RECOVERY;
import static org.apache.flink.runtime.scheduler.SchedulerTestingUtils.acknowledgePendingCheckpoint;
import static org.apache.flink.runtime.scheduler.SchedulerTestingUtils.failPendingCheckpoint;
import static org.apache.flink.runtime.update.JobUpdateOptions.CheckpointTriggerType.BEST_EFFORT;
import static org.apache.flink.runtime.update.JobUpdateOptions.CheckpointTriggerType.FORCED;
import static org.apache.flink.runtime.update.JobUpdateOptions.CheckpointTriggerType.NONE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Tests for job update. */
public class JobUpdateManagerTest extends TestLogger {

    @ClassRule
    public static final TestExecutorResource<ScheduledExecutorService> EXECUTOR_RESOURCE =
            TestingUtils.defaultExecutorResource();

    private static final Time testingTimeout = Time.seconds(60L);
    private final ManuallyTriggeredScheduledExecutor taskRestartExecutor =
            new ManuallyTriggeredScheduledExecutor();
    private JobGraphStore jobGraphWriter;
    private SchedulerBase newScheduler;
    private JobGraph newJobGraph;
    private CompletableFuture<Acknowledge> triggerCheckpointFuture;
    private CheckpointIDCounter checkpointIDCounter;
    private boolean hasDisconnectedAndReleasedTaskManagers;
    private boolean hasAssignedPreferredLocations;
    private boolean hasFatalError;
    private ComponentMainThreadExecutor mainThreadExecutor;
    private SimpleAckingTaskManagerGateway gateway;
    private TaskManagerLocation taskManagerLocation;
    private Map<String, Metric> metricMap;
    private final JobManagerJobMetricGroup metricGroup =
            new UnregisteredMetricGroups.UnregisteredJobManagerJobMetricGroup() {
                @Override
                protected void addMetric(String name, Metric metric) {
                    metricMap.put(name, metric);
                }
            };

    private static DefaultCompletedCheckpointStore<IntegerResourceVersion>
            createCompletedCheckpointStore(
                    ZooKeeperTestEnvironment zookeeper,
                    String checkpointPath,
                    int maxNumberCheckpointsToRetain,
                    Executor executor)
                    throws Exception {
        final ZooKeeperStateHandleStore<CompletedCheckpoint> checkpointsInZooKeeper =
                ZooKeeperUtils.createZooKeeperStateHandleStore(
                        zookeeper.getClient(),
                        checkpointPath,
                        new TestingRetrievableStateStorageHelper<>());

        return new DefaultCompletedCheckpointStore<>(
                maxNumberCheckpointsToRetain,
                maxNumberCheckpointsToRetain,
                checkpointsInZooKeeper,
                ZooKeeperCheckpointStoreUtil.INSTANCE,
                DefaultCompletedCheckpointStoreUtils.retrieveCompletedCheckpoints(
                        checkpointsInZooKeeper, ZooKeeperCheckpointStoreUtil.INSTANCE),
                SharedStateRegistry.DEFAULT_FACTORY.create(
                        Executors.directExecutor(), emptyList(), RestoreMode.DEFAULT),
                executor);
    }

    @Before
    public void setup() throws Exception {
        jobGraphWriter = TestingJobGraphStore.newBuilder().build();
        jobGraphWriter.start(new TestingJobGraphListener());
        mainThreadExecutor = ComponentMainThreadExecutorServiceAdapter.forMainThread();
        gateway = new SimpleAckingTaskManagerGateway();
        triggerCheckpointFuture = new CompletableFuture<>();
        AtomicInteger id = new AtomicInteger(0);
        checkpointIDCounter =
                TestingCheckpointIDCounter.builder()
                        .withGetAndIncrementSupplier(id::getAndIncrement)
                        .withGetSupplier(id::get)
                        .build();
        metricMap = new HashMap<>();
        taskManagerLocation = new LocalTaskManagerLocation();
    }

    @After
    public void tearDown() throws Exception {
        newScheduler = null;
        hasDisconnectedAndReleasedTaskManagers = false;
        hasFatalError = false;
        newJobGraph = null;
        jobGraphWriter
                .getJobIds()
                .forEach(
                        jobId ->
                                jobGraphWriter.localCleanupAsync(
                                        jobId, Executors.directExecutor()));
    }

    @Test
    public void testRescalingJob() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        // The job will go through the following stages:
        // 1. Original job running
        // 2. Hot-update to 5 parallelism
        List<TaskDeploymentDescriptor> tdds = new ArrayList<>();
        final CountDownLatch taskSubmittedLatch = new CountDownLatch(6);
        gateway.setSubmitConsumer(
                tdd -> {
                    tdds.add(tdd);
                    taskSubmittedLatch.countDown();
                });
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                5, gateway, taskManagerLocation));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update and wait completed
        triggerUpdateAndWaitUntilJobUpdateInStatus(
                5, NONE, jobUpdateManager, JobUpdateStatus.COMPLETED, jobGraph.getJobID());

        // Verify if the new JobGraph is working
        assertNotNull(newScheduler);
        ExecutionGraph eg2 = newScheduler.getExecutionGraph();
        verifyNewJobGraphIsWorking(eg2, 5);
        // Verify if the update process is correct
        assertFalse(hasFatalError);
        assertFalse(hasDisconnectedAndReleasedTaskManagers);
        assertFalse(
                triggerCheckpointFuture.isDone()
                        && !triggerCheckpointFuture.isCompletedExceptionally());
        assertEquals(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()), newJobGraph);
        // wait deploy tasks
        taskSubmittedLatch.await();
        assertEquals(tdds.size(), 6);
        // TODO
        //        assertFalse(tdds.get(0).isLazyRestoreTaskState());
        //        assertFalse(tdds.get(0).useRescalableTaskLocalStateStore());
        //
        //        assertTrue(tdds.get(1).isLazyRestoreTaskState());
        //        assertTrue(tdds.get(2).isLazyRestoreTaskState());
        //        assertTrue(tdds.get(3).isLazyRestoreTaskState());
        //        assertTrue(tdds.get(4).isLazyRestoreTaskState());
        //        assertTrue(tdds.get(5).isLazyRestoreTaskState());
        //        assertTrue(tdds.get(1).useRescalableTaskLocalStateStore());
        //        assertTrue(tdds.get(2).useRescalableTaskLocalStateStore());
        //        assertTrue(tdds.get(3).useRescalableTaskLocalStateStore());
        //        assertTrue(tdds.get(4).useRescalableTaskLocalStateStore());
        //        assertTrue(tdds.get(5).useRescalableTaskLocalStateStore());
        verifyNotInJobUpdate(jobUpdateManager);

        assertTrue(hasAssignedPreferredLocations);
    }

    @Test
    public void testReplaceJob() throws Exception {
        // build one node JobGraph
        JobGraph oldJob = createSingleVertexJobGraph(1);
        JobGraph newJob = createSingleVertexJobGraph(2);
        newJob.setJobID(oldJob.getJobID());
        // The job will go through the following stages:
        // 1. Original job running
        // 2. Replace new job
        DefaultScheduler scheduler = createSchedulerAndScheduling(oldJob);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        oldJob,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                5, gateway, taskManagerLocation));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, oldJob);

        // Trigger job update and wait completed
        triggerReplaceJobAndWaitUntilJobUpdateInStatus(
                newJob, jobUpdateManager, JobUpdateStatus.COMPLETED, oldJob.getJobID());

        // Verify if the new JobGraph is working
        assertNotNull(newScheduler);
        ExecutionGraph eg2 = newScheduler.getExecutionGraph();
        verifyNewJobGraphIsWorking(eg2, 2);
        // Verify if the update process is correct
        assertFalse(hasFatalError);
        assertFalse(hasDisconnectedAndReleasedTaskManagers);
        assertFalse(
                triggerCheckpointFuture.isDone()
                        && !triggerCheckpointFuture.isCompletedExceptionally());
        assertEquals(jobGraphWriter.recoverJobGraph(oldJob.getJobID()), newJobGraph);

        assertFalse(hasAssignedPreferredLocations);
    }

    @Test
    public void testReplaceJobFailsWithDifferentUserJars() throws Exception {
        // build one node JobGraph
        JobGraph oldJob = createSingleVertexJobGraph(1);
        JobGraph newJob = createSingleVertexJobGraph(2);
        newJob.setJobID(oldJob.getJobID());
        // use different user jars
        oldJob.addJar(new Path("path1"));
        newJob.addJar(new Path("path2"));
        testReplaceJobFails(
                oldJob,
                newJob,
                "The job replacement update is rejected because there is a "
                        + "difference between the new userJars [path2] and "
                        + "original userJars [path1].");
    }

    @Test
    public void testReplaceJobFailsWithDifferentJobId() throws Exception {
        // build one node JobGraph
        JobGraph oldJob = createSingleVertexJobGraph(1);
        JobGraph newJob = createSingleVertexJobGraph(2);
        testReplaceJobFails(
                oldJob,
                newJob,
                String.format(
                        "The job replacement update is rejected because there is a difference "
                                + "between the new job id %s and original job id %s.",
                        newJob.getJobID(), oldJob.getJobID()));
    }

    //    @Test
    //    public void testDisableLazyRestoreAndRescalableStateStoreByRequestConfiguration()
    //            throws Exception {
    //        // build one node JobGraph
    //        JobGraph jobGraph = createSingleVertexJobGraph(1);
    //        // The job will go through the following stages:
    //        // 1. Original job running
    //        // 2. Hot-update to 5 parallelism
    //        List<TaskDeploymentDescriptor> tdds = new ArrayList<>();
    //        final CountDownLatch taskSubmittedLatch = new CountDownLatch(6);
    //        gateway.setSubmitConsumer(
    //                tdd -> {
    //                    tdds.add(tdd);
    //                    taskSubmittedLatch.countDown();
    //                });
    //        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
    //        JobUpdateManager jobUpdateManager =
    //                createJobUpdateManager(
    //                        jobGraph,
    //                        scheduler,
    //
    // TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
    //                                5, gateway, taskManagerLocation));
    //        ExecutionGraph eg = scheduler.getExecutionGraph();
    //        assertExecutionGraphCorrect(eg, jobGraph);
    //
    //        // Trigger job update and wait completed
    //        List<JobUpdateAction> actions = new ArrayList<>();
    //        actions.add(new JobRescaleAction(5, new HashSet<>()));
    //        Configuration config = new Configuration();
    //        config.set(JobUpdateOptions.HOT_UPDATE_TRIGGER_CHECKPOINT, FORCED);
    //        config.set(JobUpdateOptions.HOT_UPDATE_LAZY_RESTORE_STATE_ENABLED, false);
    //        config.set(JobUpdateOptions.HOT_UPDATE_RESCALABLE_TASK_LOCAL_STATE_STORE_ENABLED,
    // false);
    //        JobUpdateActions jobUpdateActions =
    //                new JobUpdateActions(
    //                        "requestFrom",
    //                        "reason",
    //                        jobGraph.getJobID(),
    //                        actions,
    //                        Collections.emptyList(),
    //                        config);
    //        CompletableFuture<Integer> updateJobFuture =
    //                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
    //        int requestId = updateJobFuture.get();
    //        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
    //                jobUpdateManager.getJobUpdateActions(requestId);
    //        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.COMPLETED);
    //
    //        // wait deploy tasks
    //        taskSubmittedLatch.await();
    //        assertEquals(tdds.size(), 6);
    //        assertFalse(tdds.get(0).isLazyRestoreTaskState());
    //        assertFalse(tdds.get(1).isLazyRestoreTaskState());
    //        assertFalse(tdds.get(2).isLazyRestoreTaskState());
    //        assertFalse(tdds.get(3).isLazyRestoreTaskState());
    //        assertFalse(tdds.get(4).isLazyRestoreTaskState());
    //        assertFalse(tdds.get(5).isLazyRestoreTaskState());
    //        assertFalse(tdds.get(0).useRescalableTaskLocalStateStore());
    //        assertFalse(tdds.get(1).useRescalableTaskLocalStateStore());
    //        assertFalse(tdds.get(2).useRescalableTaskLocalStateStore());
    //        assertFalse(tdds.get(3).useRescalableTaskLocalStateStore());
    //        assertFalse(tdds.get(4).useRescalableTaskLocalStateStore());
    //        assertFalse(tdds.get(5).useRescalableTaskLocalStateStore());
    //    }

    private void testReplaceJobFails(JobGraph oldJob, JobGraph newJob, String expectedExceptionMsg)
            throws Exception {
        // The job will go through the following stages:
        // 1. Original job running
        // 2. Replace new job
        DefaultScheduler scheduler = createSchedulerAndScheduling(oldJob);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        oldJob,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                5, gateway, taskManagerLocation));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, oldJob);

        // Trigger job update and wait throw exception
        try {
            triggerReplaceJobAndWaitUntilJobUpdateInStatus(
                    newJob, jobUpdateManager, JobUpdateStatus.COMPLETED, oldJob.getJobID());
            fail("Expected exception was not thrown");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(expectedExceptionMsg));
        }
    }

    @Test
    public void testRescalingJobWithTriggerCheckpointAndRestoreFromLastCheckpoint()
            throws Exception {
        ZooKeeperTestEnvironment zookeeper = new ZooKeeperTestEnvironment(1);
        String checkpointPath = "/checkpoints";

        // this factory will recover cp from zk.
        StandaloneCheckpointRecoveryFactory recoveryFactory =
                new StandaloneCheckpointRecoveryFactory() {

                    @Override
                    public CompletedCheckpointStore createRecoveredCompletedCheckpointStore(
                            JobID jobId,
                            int maxNumberOfCheckpointsToRetain,
                            int maxNumberOfPeriodicSavepointsToRetain,
                            SharedStateRegistryFactory sharedStateRegistryFactory,
                            Executor ioExecutor,
                            org.apache.flink.runtime.jobgraph.RestoreMode restoreMode)
                            throws Exception {
                        return createCompletedCheckpointStore(
                                zookeeper, checkpointPath, 1, Executors.directExecutor());
                    }
                };

        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(2);
        // to enable periodic checkpoint
        jobGraph.getCheckpointingSettings()
                .getCheckpointCoordinatorConfiguration()
                .setCheckpointInterval(Long.MAX_VALUE - 1);

        DefaultScheduler scheduler =
                new DefaultSchedulerBuilder(
                                jobGraph, mainThreadExecutor, EXECUTOR_RESOURCE.getExecutor())
                        .setExecutionSlotAllocatorFactory(
                                SchedulerTestingUtils.newSlotSharingExecutionSlotAllocatorFactory(
                                        TestingPhysicalSlotProvider.createWithInfiniteSlotCreation(
                                                gateway)))
                        .setCheckpointRecoveryFactory(recoveryFactory)
                        .buildForUpdate(triggerCheckpointFuture, checkpointIDCounter);

        gateway.setCancelConsumer(
                id ->
                        scheduler.updateTaskExecutionState(
                                new TaskExecutionState(id, ExecutionState.CANCELED)));
        List<TaskDeploymentDescriptor> tdds = new ArrayList<>();
        final CountDownLatch taskSubmittedLatch = new CountDownLatch(3);
        gateway.setSubmitConsumer(
                tdd -> {
                    tdds.add(tdd);
                    taskSubmittedLatch.countDown();
                });
        scheduler.startScheduling();
        scheduler.triggerCheckpoint(CheckpointType.DEFAULT);

        JobUpdateManager jobUpdateManager =
                new JobUpdateManager(
                        jobGraph,
                        scheduler,
                        new TestingJobUpdateContext(
                                TestingPhysicalSlotProvider
                                        .createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                                5, gateway, taskManagerLocation),
                                Collections.singleton(taskManagerLocation.getResourceID())) {
                            @Override
                            public SchedulerNG createScheduler(
                                    JobGraph jobGraph,
                                    ExecutionDeploymentTracker tracker,
                                    JobManagerJobMetricGroup group,
                                    JobStatusListener listener)
                                    throws Exception {
                                return new DefaultSchedulerBuilder(
                                                jobGraph,
                                                mainThreadExecutor,
                                                EXECUTOR_RESOURCE.getExecutor())
                                        .setExecutionSlotAllocatorFactory(
                                                SchedulerTestingUtils
                                                        .newSlotSharingExecutionSlotAllocatorFactory(
                                                                TestingPhysicalSlotProvider
                                                                        .createWithInfiniteSlotCreation(
                                                                                gateway)))
                                        .setCheckpointRecoveryFactory(recoveryFactory)
                                        .build();
                            }
                        });

        // Trigger job update and wait completed
        triggerUpdateAndWaitUntilJobUpdateInStatus(
                1, FORCED, jobUpdateManager, JobUpdateStatus.COMPLETED, jobGraph.getJobID());
        // transition to running
        ExecutionAttemptID attemptId = getSingleAttemptId(newScheduler);
        newScheduler.updateTaskExecutionState(
                new TaskExecutionState(attemptId, ExecutionState.INITIALIZING));
        newScheduler.updateTaskExecutionState(
                new TaskExecutionState(attemptId, ExecutionState.RUNNING));

        // wait deploy tasks
        taskSubmittedLatch.await();

        // Verify the checkpoint is not leaked
        assertEquals(
                newScheduler
                        .getExecutionGraph()
                        .getCheckpointCoordinator()
                        .getCheckpointStore()
                        .getAllCheckpoints()
                        .size(),
                1);
        // Verify if the checkpointId is correct
        assertEquals(
                tdds.get(2).getTaskRestore().getRestoreCheckpointId(),
                checkpointIDCounter.get() - 1);
    }

    @Test
    public void testTriggerCheckpointWithDisablePeriodicCheckpoint() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(2);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);

        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                2, gateway, taskManagerLocation));

        // Trigger job update and wait completed
        triggerUpdateAndWaitUntilJobUpdateInStatus(
                1, FORCED, jobUpdateManager, JobUpdateStatus.COMPLETED, jobGraph.getJobID());

        // Verify if the update process is correct
        assertFalse(triggerCheckpointFuture.isDone());
    }

    @Test
    public void testTriggerBestEffortCheckpoint() throws Exception {
        mainThreadExecutor =
                ComponentMainThreadExecutorServiceAdapter.forSingleThreadExecutor(
                        java.util.concurrent.Executors.newSingleThreadScheduledExecutor());
        {
            // trigger best-effort checkpoint and successes
            testRescalingJobWithBestEffortCheckpointInternal(
                    3, true, 3, Duration.ofMillis(1), Duration.ofMinutes(1), false, false);
        }

        {
            // trigger best-effort checkpoint and timeout, the job update will complete.
            testRescalingJobWithBestEffortCheckpointInternal(
                    3, true, 3, Duration.ofMillis(1), Duration.ofSeconds(5), true, false);
        }

        {
            // trigger best-effort checkpoint and un-expected error occurs, the job update will
            // complete.
            testRescalingJobWithBestEffortCheckpointInternal(
                    3, true, 3, Duration.ofMillis(1), Duration.ofMinutes(1), false, true);
        }

        {
            // Will not trigger best-effort checkpoint because the pause is less than the
            // configuration
            testRescalingJobWithBestEffortCheckpointInternal(
                    3, false, 3, Duration.ofMinutes(10), Duration.ofMinutes(1), false, false);
        }

        {
            // Will not trigger best-effort checkpoint because the consecutive success number is
            // less than the configuration
            testRescalingJobWithBestEffortCheckpointInternal(
                    1, false, 2, Duration.ofMillis(1), Duration.ofMinutes(1), false, false);
        }

        {
            // Will not trigger best-effort checkpoint because the max e2e duration is bigger than
            // the configuration
            testRescalingJobWithBestEffortCheckpointInternal(
                    3, false, 3, Duration.ofMillis(1), Duration.ofMillis(1), false, false);
        }
    }

    private void testRescalingJobWithBestEffortCheckpointInternal(
            int triggeredCheckpointNumsBeforeUpdate,
            boolean expectTriggerBestEffortCheckpoint,
            int bestEffortCheckpointLatestConsecutiveSuccessfulNumber,
            Duration bestEffortCheckpointMinInterval,
            Duration bestEffortCheckpointTimeout,
            boolean throwTimeoutException,
            boolean throwExceptionInProcess)
            throws Exception {
        ZooKeeperTestEnvironment zookeeper = new ZooKeeperTestEnvironment(1);
        String checkpointPath = "/checkpoints";

        // this factory will recover cp from zk.
        StandaloneCheckpointRecoveryFactory recoveryFactory =
                new StandaloneCheckpointRecoveryFactory() {
                    @Override
                    public CompletedCheckpointStore createRecoveredCompletedCheckpointStore(
                            JobID jobId,
                            int maxNumberOfCheckpointsToRetain,
                            int maxNumberOfPeriodicSavepointsToRetain,
                            SharedStateRegistryFactory sharedStateRegistryFactory,
                            Executor ioExecutor,
                            RestoreMode restoreMode)
                            throws Exception {
                        return createCompletedCheckpointStore(
                                zookeeper, checkpointPath, 1, Executors.directExecutor());
                    }
                };

        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(2);
        // to enable periodic checkpoint
        jobGraph.getCheckpointingSettings()
                .getCheckpointCoordinatorConfiguration()
                .setCheckpointInterval(Long.MAX_VALUE - 1);

        DefaultScheduler scheduler =
                new DefaultSchedulerBuilder(
                                jobGraph, mainThreadExecutor, EXECUTOR_RESOURCE.getExecutor())
                        .setExecutionSlotAllocatorFactory(
                                SchedulerTestingUtils.newSlotSharingExecutionSlotAllocatorFactory(
                                        TestingPhysicalSlotProvider.createWithInfiniteSlotCreation(
                                                gateway)))
                        .setCheckpointRecoveryFactory(recoveryFactory)
                        .build();

        // Latch to indicate we have entered the cancel task phase.
        OneShotLatch enterCancelPhaseLatch = new OneShotLatch();
        // Latch to actually trigger the cancel operation when ready.
        OneShotLatch triggerCancelLatch = new OneShotLatch();

        gateway.setCancelConsumer(
                id -> {
                    // Submit the task to the thread pool to run it in a separate thread.
                    // This prevents triggerCancelLatch.await() from blocking the main thread
                    EXECUTOR_RESOURCE
                            .getExecutor()
                            .submit(
                                    () -> {
                                        try {
                                            // First, indicate that we have entered the cancel task
                                            // phase.
                                            enterCancelPhaseLatch.trigger();

                                            // Wait for the signal to perform the actual cancel
                                            // operation.
                                            triggerCancelLatch.await();

                                            mainThreadExecutor.execute(
                                                    () -> // Update the task execution state to
                                                            // CANCELED.
                                                            scheduler.updateTaskExecutionState(
                                                                    new TaskExecutionState(
                                                                            id,
                                                                            ExecutionState
                                                                                    .CANCELED)));
                                        } catch (InterruptedException e) {
                                            throw new RuntimeException(e);
                                        }
                                    });
                });

        List<CountDownLatch> checkpointTriggeredLatchList =
                new ArrayList<>(triggeredCheckpointNumsBeforeUpdate);
        for (int i = 0; i < triggeredCheckpointNumsBeforeUpdate; i++) {
            checkpointTriggeredLatchList.add(new CountDownLatch(2));
        }
        // add best-effort checkpoint trigger latch
        CountDownLatch bestEffortCheckpointTriggeredLatch =
                new CountDownLatch(expectTriggerBestEffortCheckpoint ? 2 : 0);

        gateway.setCheckpointConsumer(
                (executionAttemptID, jobId, checkpointId, timestamp, checkpointOptions) -> {
                    for (CountDownLatch latch : checkpointTriggeredLatchList) {
                        if (latch.getCount() > 0) {
                            latch.countDown();
                            return;
                        }
                    }
                    bestEffortCheckpointTriggeredLatch.countDown();
                });

        List<TaskDeploymentDescriptor> tdds = new ArrayList<>();
        final CountDownLatch taskSubmittedLatch = new CountDownLatch(3);
        gateway.setSubmitConsumer(
                tdd -> {
                    tdds.add(tdd);
                    taskSubmittedLatch.countDown();
                });
        CompletableFuture.runAsync(
                        () -> {
                            scheduler.startScheduling();
                            // transition to running
                            for (ExecutionAttemptID attemptId :
                                    scheduler
                                            .getExecutionGraph()
                                            .getRegisteredExecutions()
                                            .keySet()) {
                                scheduler.updateTaskExecutionState(
                                        new TaskExecutionState(
                                                attemptId, ExecutionState.INITIALIZING));
                                scheduler.updateTaskExecutionState(
                                        new TaskExecutionState(attemptId, ExecutionState.RUNNING));
                            }
                        },
                        mainThreadExecutor)
                .join();

        long lastCheckpointId =
                triggerAndAcknowledgeCheckpoint(jobGraph, scheduler, checkpointTriggeredLatchList);

        TestingJobUpdateContext context =
                new TestingJobUpdateContext(
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                1, gateway, taskManagerLocation),
                        Collections.singleton(taskManagerLocation.getResourceID())) {
                    @Override
                    public SchedulerNG createScheduler(
                            JobGraph jobGraph,
                            ExecutionDeploymentTracker tracker,
                            JobManagerJobMetricGroup group,
                            JobStatusListener listener)
                            throws Exception {
                        return new DefaultSchedulerBuilder(
                                        jobGraph,
                                        mainThreadExecutor,
                                        EXECUTOR_RESOURCE.getExecutor())
                                .setExecutionSlotAllocatorFactory(
                                        SchedulerTestingUtils
                                                .newSlotSharingExecutionSlotAllocatorFactory(
                                                        TestingPhysicalSlotProvider
                                                                .createWithInfiniteSlotCreation(
                                                                        gateway)))
                                .setCheckpointRecoveryFactory(recoveryFactory)
                                .build();
                    }
                };
        context.configuration.set(
                JobUpdateOptions
                        .HOT_UPDATE_BEST_EFFORT_CHECKPOINT_LATEST_CONSECUTIVE_SUCCESSFUL_NUMBER,
                bestEffortCheckpointLatestConsecutiveSuccessfulNumber);
        context.configuration.set(
                JobUpdateOptions.HOT_UPDATE_BEST_EFFORT_CHECKPOINT_TIMEOUT,
                bestEffortCheckpointTimeout);
        context.configuration.set(
                JobUpdateOptions.HOT_UPDATE_BEST_EFFORT_CHECKPOINT_MIN_INTERVAL,
                bestEffortCheckpointMinInterval);

        JobUpdateManager jobUpdateManager = new JobUpdateManager(jobGraph, scheduler, context);

        // Trigger job update and wait completed
        Configuration configuration = new Configuration();
        configuration.set(JobUpdateOptions.HOT_UPDATE_TRIGGER_CHECKPOINT, BEST_EFFORT);
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(1, new HashSet<>()));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        configuration);
        CompletableFuture<Integer> updateJobFuture =
                CompletableFuture.supplyAsync(
                                () ->
                                        jobUpdateManager.updateJob(
                                                jobGraphWriter, jobUpdateActions, false, 0),
                                mainThreadExecutor)
                        .join();

        if (expectTriggerBestEffortCheckpoint) {
            if (throwTimeoutException) {
                enterCancelPhaseLatch.await();

                try {
                    long bestEffortCpId = lastCheckpointId + 1;
                    CompletableFuture.runAsync(
                                    () -> {
                                        try {
                                            acknowledgePendingCheckpoint(scheduler, bestEffortCpId);
                                        } catch (CheckpointException e) {
                                            throw new RuntimeException(e);
                                        }
                                    })
                            .join();
                    fail("should have failed with an exception");
                } catch (Exception e) {
                    // expected
                }

            } else if (throwExceptionInProcess) {
                failLastPendingCheckpoint(
                        scheduler,
                        bestEffortCheckpointTriggeredLatch,
                        new CheckpointException(CheckpointFailureReason.TASK_CHECKPOINT_FAILURE));
            } else {
                lastCheckpointId =
                        completeCheckpoint(jobGraph, scheduler, bestEffortCheckpointTriggeredLatch);
            }
        }

        triggerCancelLatch.trigger();

        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.COMPLETED);

        // wait deploy tasks
        taskSubmittedLatch.await();
        // transition to running
        ExecutionAttemptID attemptId = getSingleAttemptId(newScheduler);
        CompletableFuture.runAsync(
                        () -> {
                            newScheduler.updateTaskExecutionState(
                                    new TaskExecutionState(attemptId, ExecutionState.INITIALIZING));
                            newScheduler.updateTaskExecutionState(
                                    new TaskExecutionState(attemptId, ExecutionState.RUNNING));
                        },
                        mainThreadExecutor)
                .join();

        // Verify the checkpoint is not leaked
        assertEquals(
                newScheduler
                        .getExecutionGraph()
                        .getCheckpointCoordinator()
                        .getCheckpointStore()
                        .getAllCheckpoints()
                        .size(),
                1);
        assertEquals(
                newScheduler
                        .getExecutionGraph()
                        .getCheckpointCoordinator()
                        .getCheckpointStore()
                        .getAllCheckpoints()
                        .get(0)
                        .getCheckpointID(),
                lastCheckpointId);
        // Verify if the checkpointId is correct
        assertEquals(tdds.get(2).getTaskRestore().getRestoreCheckpointId(), lastCheckpointId);
    }

    /**
     * Triggers and completes checkpoints before job update.
     *
     * @param checkpointTriggeredLatchList a list of latches for triggered checkpoints.
     * @return The last checkpointId.
     */
    private long triggerAndAcknowledgeCheckpoint(
            JobGraph jobGraph,
            DefaultScheduler scheduler,
            List<CountDownLatch> checkpointTriggeredLatchList)
            throws Exception {
        long checkpointId = 0L;
        for (CountDownLatch latch : checkpointTriggeredLatchList) {
            CompletableFuture.runAsync(
                            () -> scheduler.triggerCheckpoint(CheckpointType.DEFAULT),
                            mainThreadExecutor)
                    .join();
            checkpointId = completeCheckpoint(jobGraph, scheduler, latch);
        }
        return checkpointId;
    }

    private long completeCheckpoint(
            JobGraph jobGraph, DefaultScheduler scheduler, CountDownLatch checkpointTriggeredLatch)
            throws Exception {
        long checkpointId;
        checkpointTriggeredLatch.await();
        Set<Map.Entry<Long, PendingCheckpoint>> pendingCheckpoints =
                scheduler
                        .getExecutionGraph()
                        .getCheckpointCoordinator()
                        .getPendingCheckpoints()
                        .entrySet();
        Map<OperatorID, OperatorState> operatorStates =
                pendingCheckpoints.iterator().next().getValue().getOperatorStates();
        for (JobVertex jobVertex : jobGraph.getVertices()) {
            for (OperatorIDPair operatorID : jobVertex.getOperatorIDs()) {
                operatorStates.put(
                        operatorID.getGeneratedOperatorID(),
                        new FullyFinishedOperatorState(
                                operatorID.getGeneratedOperatorID(), 1, 32768));
            }
        }

        checkpointId = pendingCheckpoints.iterator().next().getKey();
        CompletableFuture.runAsync(
                        () -> {
                            try {
                                acknowledgePendingCheckpoint(scheduler, checkpointId);
                            } catch (CheckpointException e) {
                                throw new RuntimeException(e);
                            }
                        },
                        mainThreadExecutor)
                .join();
        return checkpointId;
    }

    private void failLastPendingCheckpoint(
            final DefaultScheduler scheduler,
            CountDownLatch checkpointTriggeredLatch,
            CheckpointException checkpointException)
            throws Exception {
        checkpointTriggeredLatch.await();
        long checkpointId =
                scheduler
                        .getExecutionGraph()
                        .getCheckpointCoordinator()
                        .getPendingCheckpoints()
                        .values()
                        .iterator()
                        .next()
                        .getCheckpointID();
        CompletableFuture.runAsync(
                        () -> failPendingCheckpoint(scheduler, checkpointId, checkpointException),
                        mainThreadExecutor)
                .join();
    }

    @Test
    public void testRescalingJobWithDisconnectTaskManagers() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(5);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                1, gateway, taskManagerLocation));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update and wait completed
        triggerUpdateAndWaitUntilJobUpdateInStatus(
                1, NONE, jobUpdateManager, JobUpdateStatus.COMPLETED, jobGraph.getJobID());

        // Verify if the new JobGraph is working
        assertNotNull(newScheduler);
        ExecutionGraph eg2 = newScheduler.getExecutionGraph();
        verifyNewJobGraphIsWorking(eg2, 1);

        // Verify if the update process is correct
        assertTrue(hasDisconnectedAndReleasedTaskManagers);
        assertEquals(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()), newJobGraph);
        verifyNotInJobUpdate(jobUpdateManager);
    }

    @Test
    public void testRescalingJobWithClearNetworkMemory() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        JobVertex jobVertex = jobGraph.getVerticesAsArray()[0];
        SlotSharingGroup slotSharingGroup = jobVertex.getSlotSharingGroup();
        ResourceProfile profile =
                ResourceProfile.newBuilder(ResourceProfile.ANY)
                        .setTaskHeapMemoryMB(10)
                        .setNetworkMemory(MemorySize.MAX_VALUE)
                        .build();
        slotSharingGroup.setResourceProfile(profile);

        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                5, gateway, taskManagerLocation));

        // Trigger job update and wait completed
        triggerUpdateAndWaitUntilJobUpdateInStatus(
                5, NONE, jobUpdateManager, JobUpdateStatus.COMPLETED, jobGraph.getJobID());

        // Verify if the new JobGraph is working
        assertNotNull(newScheduler);
        ExecutionGraph eg2 = newScheduler.getExecutionGraph();
        ResourceProfile profile2 =
                Objects.requireNonNull(eg2.getJobVertex(jobVertex.getID()))
                        .getSlotSharingGroup()
                        .getResourceProfile();
        assertEquals(
                slotSharingGroup.getResourceProfile().getTaskHeapMemory(),
                profile2.getTaskHeapMemory());
        assertEquals(profile2.getNetworkMemory(), MemorySize.ZERO);
        assertEquals(
                slotSharingGroup.getResourceProfile().getNetworkMemory(), MemorySize.MAX_VALUE);
        // fine-grained job do not support local recovery
        assertFalse(hasAssignedPreferredLocations);
    }

    @Test
    public void testRescalingJobWithJobModificationExceptionWhenTriggerCheckpoint()
            throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        jobGraph.getCheckpointingSettings()
                .getCheckpointCoordinatorConfiguration()
                .setCheckpointInterval(Long.MAX_VALUE - 1);
        TestingPhysicalSlotProvider provider =
                TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                        5, gateway, taskManagerLocation);
        DefaultScheduler scheduler = createScheduler(jobGraph, provider);
        scheduler.startScheduling();
        triggerCheckpointFuture.completeExceptionally(
                new FlinkException("To fail checkpoint trigger"));

        JobUpdateManager jobUpdateManager = createJobUpdateManager(jobGraph, scheduler, provider);

        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update and wait failed
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                triggerUpdateAndWaitUntilJobUpdateInStatus(
                        5, FORCED, jobUpdateManager, JobUpdateStatus.FAILED, jobGraph.getJobID());

        // Verify if the update process is correct
        assertTrue(updateStatus.get().getFailure() instanceof JobModificationException);
        assertFalse(hasFatalError);
        assertNull(newJobGraph);
        assertNull(newScheduler);
        assertNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
        verifyNotInJobUpdate(jobUpdateManager);
        // check checkpoint periodic schedule started
        assertNotNull(scheduler.getExecutionGraph().getCheckpointCoordinator());
        assertTrue(
                scheduler
                        .getExecutionGraph()
                        .getCheckpointCoordinator()
                        .isPeriodicCheckpointingStarted());

        // check slot after hot-update completed
        assertEquals(1, provider.getReservedSlots().size());
        assertEquals(4, provider.getFreeSlots().get(ResourceProfile.UNKNOWN).size());
        assertEquals(0, provider.getPendingRequests().size());
    }

    @Test
    public void testRescalingJobWithJobModificationExceptionWhenCreateNewScheduler()
            throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        jobGraph.getCheckpointingSettings()
                .getCheckpointCoordinatorConfiguration()
                .setCheckpointInterval(Long.MAX_VALUE - 1);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                new JobUpdateManager(
                        jobGraph,
                        scheduler,
                        new TestingJobUpdateContext(
                                TestingPhysicalSlotProvider
                                        .createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                                5, gateway, taskManagerLocation),
                                Collections.singleton(taskManagerLocation.getResourceID())) {
                            @Override
                            public SchedulerNG createScheduler(
                                    JobGraph jobGraph,
                                    ExecutionDeploymentTracker tracker,
                                    JobManagerJobMetricGroup group,
                                    JobStatusListener listener) {
                                throw new RuntimeException("test");
                            }
                        });

        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update and wait failed
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                triggerUpdateAndWaitUntilJobUpdateInStatus(
                        5, FORCED, jobUpdateManager, JobUpdateStatus.FAILED, jobGraph.getJobID());

        // Verify if the update process is correct
        assertTrue(updateStatus.get().getFailure() instanceof JobModificationException);
        assertFalse(hasFatalError);
        assertNull(newJobGraph);
        assertNull(newScheduler);
        assertNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
        verifyNotInJobUpdate(jobUpdateManager);
        // check checkpoint periodic schedule started
        assertNotNull(scheduler.getExecutionGraph().getCheckpointCoordinator());
        assertTrue(
                scheduler
                        .getExecutionGraph()
                        .getCheckpointCoordinator()
                        .isPeriodicCheckpointingStarted());
    }

    @Test
    public void testRescalingJobWithFatalError() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(5);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);

        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                5, gateway, taskManagerLocation));

        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update and wait fatal error
        assertNotNull(jobUpdateManager);
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(1, new HashSet<>()));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        // Use ThrowingJobGraphWriter to trigger a fatal error when persist jobGraph.
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(
                        ThrowingJobGraphWriter.INSTANCE, jobUpdateActions, false, 0);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.FAILED);

        // Verify if the update process is correct
        assertTrue(hasFatalError);
        assertNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
        verifyNotInJobUpdate(jobUpdateManager);
    }

    @Test
    public void testRescalingVertex() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                5, gateway, taskManagerLocation));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);
        // Trigger job update
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobVertexRescaleAction(jobGraph.getVerticesAsArray()[0].getID(), 5));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.COMPLETED);
        // Verify if the new JobGraph is working
        assertNotNull(newScheduler);
        ExecutionGraph eg2 = newScheduler.getExecutionGraph();
        verifyNewJobGraphIsWorking(eg2, 5);
        verifyNotInJobUpdate(jobUpdateManager);
    }

    @Test
    public void testRescalingJobAndVertex() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                5, gateway, taskManagerLocation));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);
        // Trigger job update
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(10, new HashSet<>()));
        actions.add(new JobVertexRescaleAction(jobGraph.getVerticesAsArray()[0].getID(), 5));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.COMPLETED);

        // Verify if the new JobGraph is working
        assertNotNull(newScheduler);
        ExecutionGraph eg2 = newScheduler.getExecutionGraph();
        verifyNewJobGraphIsWorking(eg2, 5);
        verifyNotInJobUpdate(jobUpdateManager);
    }

    @Test
    public void testRescalingJobWithJobUpdateActionException() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                5, gateway, taskManagerLocation));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update and wait failed
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobVertexRescaleAction(new JobVertexID(), 5));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        jobUpdateManager
                .updateJob(jobGraphWriter, jobUpdateActions, false, 0)
                .handle(
                        (ignored, throwable) -> {
                            JobUpdateRequestRejectionException exception =
                                    (JobUpdateRequestRejectionException)
                                            ExceptionUtils.stripCompletionException(throwable);
                            assertEquals(
                                    exception.getRejectionType(),
                                    JobUpdateRequestRejectionType.INVALID_REQUEST);
                            return null;
                        })
                .join();

        assertNull(newJobGraph);
        assertNull(newScheduler);
        assertNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
        verifyNotInJobUpdate(jobUpdateManager);
    }

    @Test
    public void testRescalingJobWithJobUpgrading() throws Exception {
        // build one node JobGraph with 2 tasks
        JobGraph jobGraph = createSingleVertexJobGraph(2);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                5, gateway, taskManagerLocation));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        JobVertexID jobVertexId = jobGraph.getVerticesAsArray()[0].getID();
        // set grey upgrade to task1
        eg.updateJobUpgradeInfo(
                "v1",
                Collections.singletonMap(jobVertexId, Collections.singletonList(1)),
                Collections.emptyMap(),
                "abc.jar");

        // Trigger job update and wait failed
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobVertexRescaleAction(jobVertexId, 5));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        jobUpdateManager
                .updateJob(jobGraphWriter, jobUpdateActions, false, 0)
                .handle(
                        (ignored, throwable) -> {
                            JobUpdateRequestRejectionException exception =
                                    (JobUpdateRequestRejectionException)
                                            ExceptionUtils.stripCompletionException(throwable);
                            assertEquals(
                                    exception.getRejectionType(),
                                    JobUpdateRequestRejectionType.JOB_GREY_UPGRADING);
                            return null;
                        })
                .join();

        assertNull(newJobGraph);
        assertNull(newScheduler);
        assertNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
        verifyNotInJobUpdate(jobUpdateManager);

        // set grey upgrade to task0
        eg.updateJobUpgradeInfo(
                "v1",
                Collections.singletonMap(jobVertexId, Collections.singletonList(0)),
                Collections.emptyMap(),
                "abc.jar");

        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 1);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.COMPLETED);
    }

    @Test
    public void testRescalingJobWithNoValidParallelismException() throws Exception {
        // build one node JobGraph.
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                1, gateway, taskManagerLocation));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update to original parallelism and wait failed
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobVertexRescaleAction(jobGraph.getVerticesAsArray()[0].getID(), 1));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        jobUpdateManager
                .updateJob(jobGraphWriter, jobUpdateActions, false, 0)
                .handle(
                        (ignored, throwable) -> {
                            JobUpdateRequestRejectionException exception =
                                    (JobUpdateRequestRejectionException)
                                            ExceptionUtils.stripCompletionException(throwable);
                            assertEquals(
                                    exception.getRejectionType(),
                                    JobUpdateRequestRejectionType.NOTHING_CHANGED);
                            return null;
                        })
                .join();

        assertNull(newJobGraph);
        assertNull(newScheduler);
        assertNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
        verifyNotInJobUpdate(jobUpdateManager);
    }

    @Test
    public void testRescalingJobWithNoVertexCanRescaleException() throws Exception {
        // build one node JobGraph.
        JobVertex source = new JobVertex("vertex1");
        source.setParallelism(1);
        source.setInvokableClass(AbstractInvokable.class);
        JobGraph jobGraph = JobGraphTestUtils.streamingJobGraph(source);
        source.setParallelismConfigured(true);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                5, gateway, taskManagerLocation));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update to original parallelism and wait failed
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(5, new HashSet<>()));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        jobUpdateManager
                .updateJob(jobGraphWriter, jobUpdateActions, false, 0)
                .handle(
                        (ignored, throwable) -> {
                            JobUpdateRequestRejectionException exception =
                                    (JobUpdateRequestRejectionException)
                                            ExceptionUtils.stripCompletionException(throwable);
                            assertEquals(
                                    exception.getRejectionType(),
                                    JobUpdateRequestRejectionType.NOTHING_CHANGED);
                            return null;
                        })
                .join();

        assertNull(newJobGraph);
        assertNull(newScheduler);
        assertNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
        verifyNotInJobUpdate(jobUpdateManager);
    }

    @Test
    public void testRescalingJobWithNoResourceAvailableException() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider
                                .createWithLimitedAmountOfPhysicalSlotsAndLastOneFailCreationForUpdate(
                                        5, new NoResourceAvailableException(), gateway));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update and wait completed
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(5, new HashSet<>()));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.COMPLETED);

        assertNotNull(newJobGraph);
        assertNotNull(newScheduler);
        assertFalse(hasFatalError);
        assertNotNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
        ExecutionGraph eg2 = newScheduler.getExecutionGraph();
        verifyNewJobGraphIsWorking(eg2, 5);
        verifyNotInJobUpdate(jobUpdateManager);
    }

    @Test
    public void testRescalingJobWithTimeoutException() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider
                                .createWithLimitedAmountOfPhysicalSlotsAndLastOneFailCreationForUpdate(
                                        5, new TimeoutException(), gateway));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update and wait completed
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(5, new HashSet<>()));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.COMPLETED);

        assertNotNull(newJobGraph);
        assertNotNull(newScheduler);
        assertFalse(hasFatalError);
        assertNotNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
        ExecutionGraph eg2 = newScheduler.getExecutionGraph();
        verifyNewJobGraphIsWorking(eg2, 5);
        verifyNotInJobUpdate(jobUpdateManager);
    }

    @Test
    public void testRescalingJobFullFillResourceAndUpdatedCompleted() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        TestingPhysicalSlotProvider provider =
                TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                        5, gateway, taskManagerLocation);
        DefaultScheduler scheduler = createScheduler(jobGraph, provider);
        gateway.setCancelConsumer(
                id ->
                        scheduler.updateTaskExecutionState(
                                new TaskExecutionState(id, ExecutionState.CANCELED)));
        scheduler.startScheduling();
        // check slot before hot-update
        assertEquals(1, provider.getRequests().size());
        assertEquals(1, provider.getReservedSlots().size());
        assertEquals(0, provider.getFreeSlots().size());
        assertEquals(0, provider.getPendingRequests().size());

        JobUpdateManager jobUpdateManager =
                new JobUpdateManager(
                        jobGraph,
                        scheduler,
                        new TestingJobUpdateContext(
                                provider,
                                Collections.singleton(taskManagerLocation.getResourceID())) {
                            @Override
                            public void updateJobGraphAndScheduler(
                                    JobGraph jobGraph,
                                    SchedulerNG scheduler,
                                    JobManagerJobMetricGroup group,
                                    ExecutionDeploymentTracker tracker,
                                    JobMaster.JobManagerJobStatusListener listener) {
                                JobUpdateManagerTest.this.newScheduler = (SchedulerBase) scheduler;
                                JobUpdateManagerTest.this.newJobGraph = jobGraph;
                                // check slots before start new scheduler
                                assertEquals(5, provider.getRequests().size());
                                assertEquals(0, provider.getReservedSlots().size());
                                assertEquals(1, provider.getFreeSlots().size());
                                assertEquals(
                                        5,
                                        provider.getFreeSlots()
                                                .get(ResourceProfile.UNKNOWN)
                                                .size());
                                assertEquals(0, provider.getPendingRequests().size());
                            }
                        });

        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update and wait completed
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(5, new HashSet<>()));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.COMPLETED);

        ExecutionGraph eg2 = newScheduler.getExecutionGraph();
        verifyNewJobGraphIsWorking(eg2, 5);
        verifyNotInJobUpdate(jobUpdateManager);
        // check slot after hot-update completed
        assertEquals(5, provider.getReservedSlots().size());
        assertEquals(0, provider.getFreeSlots().size());
        assertEquals(0, provider.getPendingRequests().size());
    }

    @Test
    public void testDisablePreAllocateResourcesWithRequestConfiguration() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        TestingPhysicalSlotProvider provider =
                TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                        5, gateway, taskManagerLocation);
        DefaultScheduler scheduler = createScheduler(jobGraph, provider);
        gateway.setCancelConsumer(
                id ->
                        scheduler.updateTaskExecutionState(
                                new TaskExecutionState(id, ExecutionState.CANCELED)));
        scheduler.startScheduling();
        // check slot before hot-update
        assertEquals(1, provider.getRequests().size());
        assertEquals(1, provider.getReservedSlots().size());
        assertEquals(0, provider.getFreeSlots().size());
        assertEquals(0, provider.getPendingRequests().size());

        JobUpdateManager jobUpdateManager =
                new JobUpdateManager(
                        jobGraph,
                        scheduler,
                        new TestingJobUpdateContext(
                                provider,
                                Collections.singleton(taskManagerLocation.getResourceID())) {
                            @Override
                            public void updateJobGraphAndScheduler(
                                    JobGraph jobGraph,
                                    SchedulerNG scheduler,
                                    JobManagerJobMetricGroup group,
                                    ExecutionDeploymentTracker tracker,
                                    JobMaster.JobManagerJobStatusListener listener) {
                                JobUpdateManagerTest.this.newScheduler = (SchedulerBase) scheduler;
                                JobUpdateManagerTest.this.newJobGraph = jobGraph;
                                // check slots before start new scheduler to validate pre-allocate
                                // resources
                                assertEquals(1, provider.getRequests().size());
                                assertEquals(0, provider.getReservedSlots().size());
                                assertEquals(0, provider.getPendingRequests().size());
                            }
                        });

        // Trigger job update and wait completed
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(5, new HashSet<>()));
        Configuration configuration = new Configuration();
        configuration.set(JobUpdateOptions.HOT_UPDATE_PRE_ALLOCATE_RESOURCES_ENABLED, false);
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        configuration);
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.COMPLETED);
    }

    @Test
    public void testFreePreAllocatedSlotsWhenOccursFatalError() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        TestingPhysicalSlotProvider provider =
                TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                        5, gateway, taskManagerLocation);
        DefaultScheduler scheduler = createScheduler(jobGraph, provider);

        // throw exception when close old job
        gateway.setCancelConsumer(
                id -> {
                    throw new RuntimeException();
                });

        scheduler.startScheduling();
        JobUpdateManager jobUpdateManager = createJobUpdateManager(jobGraph, scheduler, provider);

        // Trigger job update and wait failed
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(5, new HashSet<>()));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.FAILED);

        // check slot after hot-update completed
        assertTrue(hasFatalError);
        assertEquals(1, provider.getReservedSlots().size());
        assertEquals(4, provider.getFreeSlots().get(ResourceProfile.UNKNOWN).size());
        assertEquals(0, provider.getPendingRequests().size());
    }

    @Test
    public void testRescalingJobNotFullFillResourceAndUpdatedCompleted() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        TestingPhysicalSlotProvider provider =
                TestingPhysicalSlotProvider
                        .createWithLimitedAmountOfPhysicalSlotsAndLastOneFailCreationForUpdate(
                                5, new NoResourceAvailableException(), gateway);
        DefaultScheduler scheduler = createScheduler(jobGraph, provider);
        gateway.setCancelConsumer(
                id ->
                        scheduler.updateTaskExecutionState(
                                new TaskExecutionState(id, ExecutionState.CANCELED)));
        scheduler.startScheduling();
        // check slot before hot-update
        assertEquals(1, provider.getRequests().size());
        assertEquals(1, provider.getReservedSlots().size());
        assertEquals(0, provider.getFreeSlots().size());
        assertEquals(0, provider.getPendingRequests().size());

        JobUpdateManager jobUpdateManager =
                new JobUpdateManager(
                        jobGraph,
                        scheduler,
                        new TestingJobUpdateContext(
                                provider,
                                Collections.singleton(taskManagerLocation.getResourceID())) {
                            @Override
                            public void updateJobGraphAndScheduler(
                                    JobGraph jobGraph,
                                    SchedulerNG scheduler,
                                    JobManagerJobMetricGroup group,
                                    ExecutionDeploymentTracker tracker,
                                    JobMaster.JobManagerJobStatusListener listener) {
                                JobUpdateManagerTest.this.newScheduler = (SchedulerBase) scheduler;
                                JobUpdateManagerTest.this.newJobGraph = jobGraph;
                                // check slots before start new scheduler
                                assertEquals(10, provider.getRequests().size());
                                assertEquals(0, provider.getReservedSlots().size());
                                assertEquals(1, provider.getFreeSlots().size());
                                assertEquals(
                                        4,
                                        provider.getFreeSlots()
                                                .get(ResourceProfile.UNKNOWN)
                                                .size());
                                assertEquals(0, provider.getPendingRequests().size());
                            }
                        });

        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update and wait completed
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(10, new HashSet<>()));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.COMPLETED);

        ExecutionGraph eg2 = newScheduler.getExecutionGraph();
        verifyNewJobGraphIsWorking(eg2, 10);
        verifyNotInJobUpdate(jobUpdateManager);
        // check slot after hot-update completed
        assertEquals(4, provider.getReservedSlots().size());
        assertEquals(0, provider.getFreeSlots().size());
        assertEquals(6, provider.getPendingRequests().size());
    }

    @Test
    public void testRescalingJobNotFullFillResourceAndUpdatedFailed() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(1);
        jobGraph.getCheckpointingSettings()
                .getCheckpointCoordinatorConfiguration()
                .setCheckpointInterval(Long.MAX_VALUE - 1);
        TestingPhysicalSlotProvider provider =
                TestingPhysicalSlotProvider
                        .createWithLimitedAmountOfPhysicalSlotsAndLastOneFailCreationForUpdate(
                                5, new FlinkException("test"), gateway);
        DefaultScheduler scheduler = createScheduler(jobGraph, provider);
        gateway.setCancelConsumer(
                id ->
                        scheduler.updateTaskExecutionState(
                                new TaskExecutionState(id, ExecutionState.CANCELED)));
        scheduler.startScheduling();
        // check slot before hot-update
        assertEquals(1, provider.getRequests().size());
        assertEquals(1, provider.getReservedSlots().size());
        assertEquals(0, provider.getFreeSlots().size());
        assertEquals(0, provider.getPendingRequests().size());

        JobUpdateManager jobUpdateManager = createJobUpdateManager(jobGraph, scheduler, provider);
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);

        // Trigger job update and wait failed
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(10, new HashSet<>()));
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom",
                        "reason",
                        jobGraph.getJobID(),
                        actions,
                        Collections.emptyList(),
                        new Configuration());
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, JobUpdateStatus.FAILED);

        verifyNotInJobUpdate(jobUpdateManager);
        // check slot after hot-update failed
        assertEquals(1, provider.getReservedSlots().size());
        assertEquals(1, provider.getFreeSlots().size());
        assertEquals(3, provider.getFreeSlots().get(ResourceProfile.UNKNOWN).size());
        assertEquals(provider.getPendingRequests().size(), 0);
        // check checkpoint periodic schedule started
        assertNotNull(scheduler.getExecutionGraph().getCheckpointCoordinator());
        assertTrue(
                scheduler
                        .getExecutionGraph()
                        .getCheckpointCoordinator()
                        .isPeriodicCheckpointingStarted());
    }

    //    @Test
    //    public void testUpdateJobConfig() throws Exception {
    //        // build one node JobGraph
    //        JobGraph jobGraph = createSingleVertexJobGraph(5);
    //        CheckpointCoordinatorConfiguration config =
    //                jobGraph.getCheckpointingSettings().getCheckpointCoordinatorConfiguration();
    //        config.setCheckpointInterval(100L);
    //        config.setCheckpointTimeout(200L);
    //        config.setMinPauseBetweenCheckpoints(50L);
    //
    //        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
    //        JobUpdateManager jobUpdateManager =
    //                createJobUpdateManager(
    //                        jobGraph,
    //                        scheduler,
    //
    // TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
    //                                5, gateway, taskManagerLocation));
    //
    //        // set update config
    //        Configuration configuration = new Configuration();
    //        configuration.set(JobUpdateOptions.CHECKPOINTING_TIMEOUT, Duration.ofMinutes(30));
    //        configuration.set(JobUpdateOptions.CHECKPOINTING_INTERVAL, Duration.ofMinutes(40));
    //        configuration.set(JobUpdateOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS,
    // Duration.ofMinutes(10));
    //
    //        // verify checkpointCoordinator before update
    //        CheckpointCoordinator checkpointCoordinator =
    //                scheduler.getExecutionGraph().getCheckpointCoordinator();
    //        assertNotNull(checkpointCoordinator);
    //        assertEquals(checkpointCoordinator.getBaseInterval(), 100L);
    //        assertEquals(checkpointCoordinator.getCheckpointTimeout(), 200L);
    //        assertEquals(checkpointCoordinator.getMinPauseBetweenCheckpoints(), 50L);
    //
    //        // trigger config update
    //        triggerConfigUpdateAndWaitUntilJobUpdateInStatus(
    //                configuration,
    //                NONE,
    //                jobUpdateManager,
    //                JobUpdateStatus.COMPLETED,
    //                jobGraphWriter,
    //                jobGraph.getJobID());
    //
    //        // verify the result
    //        assertNotNull(newJobGraph);
    //        assertNotNull(newJobGraph.getCheckpointingSettings());
    //        CheckpointCoordinatorConfiguration checkpointCoordinatorConfiguration =
    //
    // newJobGraph.getCheckpointingSettings().getCheckpointCoordinatorConfiguration();
    //        assertNotNull(checkpointCoordinatorConfiguration);
    //        assertEquals(
    //                checkpointCoordinatorConfiguration.getCheckpointTimeout(),
    //                Duration.ofMinutes(30).toMillis());
    //        assertEquals(
    //                checkpointCoordinatorConfiguration.getCheckpointInterval(),
    //                Duration.ofMinutes(40).toMillis());
    //        assertEquals(
    //                checkpointCoordinatorConfiguration.getMinPauseBetweenCheckpoints(),
    //                Duration.ofMinutes(10).toMillis());
    //
    //        assertEquals(
    //                checkpointCoordinator.getCheckpointTimeout(),
    // Duration.ofMinutes(30).toMillis());
    //        assertEquals(checkpointCoordinator.getBaseInterval(),
    // Duration.ofMinutes(40).toMillis());
    //        assertEquals(
    //                checkpointCoordinator.getMinPauseBetweenCheckpoints(),
    //                Duration.ofMinutes(10).toMillis());
    //
    //        assertNull(newScheduler);
    //        assertFalse(hasAssignedPreferredLocations);
    //    }

    //    @Test
    //    public void testUpdateJobConfigWithFatalError() throws Exception {
    //        // build one node JobGraph
    //        JobVertex source = new JobVertex("vertex1");
    //        source.setParallelism(5);
    //        source.setInvokableClass(AbstractInvokable.class);
    //        JobGraph jobGraph = JobGraphTestUtils.streamingJobGraph(source);
    //        CheckpointCoordinatorConfiguration.CheckpointCoordinatorConfigurationBuilder builder =
    //                CheckpointCoordinatorConfiguration.builder();
    //        builder.setCheckpointInterval(100L);
    //        builder.setCheckpointTimeout(200L);
    //        jobGraph.setSnapshotSettings(
    //                new JobCheckpointingSettings(
    //                        builder.build(), null, TernaryBoolean.UNDEFINED, null, null));
    //
    //        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
    //        JobUpdateManager jobUpdateManager = createJobUpdateManager(jobGraph, scheduler, null);
    //
    //        // set update config
    //        Configuration configuration = new Configuration();
    //        configuration.set(JobUpdateOptions.CHECKPOINTING_TIMEOUT, Duration.ofMinutes(30));
    //        configuration.set(JobUpdateOptions.CHECKPOINTING_INTERVAL, Duration.ofMinutes(40));
    //
    //        // verify checkpointCoordinator before update
    //        CheckpointCoordinator checkpointCoordinator =
    //                scheduler.getExecutionGraph().getCheckpointCoordinator();
    //        assertNotNull(checkpointCoordinator);
    //        assertEquals(checkpointCoordinator.getBaseInterval(), 100L);
    //        assertEquals(checkpointCoordinator.getCheckpointTimeout(), 200L);
    //
    //        // trigger config update
    //        triggerConfigUpdateAndWaitUntilJobUpdateInStatus(
    //                configuration,
    //                NONE,
    //                jobUpdateManager,
    //                JobUpdateStatus.FAILED,
    //                ThrowingJobGraphWriter.INSTANCE,
    //                jobGraph.getJobID());
    //
    //        // verify the result
    //        assertTrue(hasFatalError);
    //        assertNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
    //        verifyNotInJobUpdate(jobUpdateManager);
    //    }

    //    @Test
    //    public void testUpdateJobConfigAndRejected() throws Exception {
    //        // build one node JobGraph
    //        JobVertex source = new JobVertex("vertex1");
    //        source.setParallelism(5);
    //        source.setInvokableClass(AbstractInvokable.class);
    //        JobGraph jobGraph = JobGraphTestUtils.streamingJobGraph(source);
    //        CheckpointCoordinatorConfiguration.CheckpointCoordinatorConfigurationBuilder builder =
    //                CheckpointCoordinatorConfiguration.builder();
    //        builder.setCheckpointInterval(100L);
    //        jobGraph.setSnapshotSettings(
    //                new JobCheckpointingSettings(
    //                        builder.build(), null, TernaryBoolean.UNDEFINED, null, null));
    //
    //        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
    //        JobUpdateManager jobUpdateManager = createJobUpdateManager(jobGraph, scheduler, null);
    //
    //        // set update config
    //        Configuration configuration = new Configuration();
    //        configuration.set(JobUpdateOptions.CHECKPOINTING_INTERVAL, Duration.ofMillis(1L));
    //
    //        // verify checkpointCoordinator before update
    //        CheckpointCoordinator checkpointCoordinator =
    //                scheduler.getExecutionGraph().getCheckpointCoordinator();
    //        assertNotNull(checkpointCoordinator);
    //        assertEquals(checkpointCoordinator.getBaseInterval(), 100L);
    //
    //        // trigger config update
    //        updateJobConfig(configuration, NONE, jobUpdateManager, jobGraphWriter,
    // jobGraph.getJobID())
    //                .handle(
    //                        (ignored, throwable) -> {
    //                            JobUpdateRequestRejectionException exception =
    //                                    (JobUpdateRequestRejectionException)
    //
    // ExceptionUtils.stripCompletionException(throwable);
    //                            assertEquals(
    //                                    exception.getRejectionType(),
    //                                    JobUpdateRequestRejectionType.INVALID_REQUEST);
    //                            return null;
    //                        })
    //                .join();
    //
    //        // verify the result
    //        assertFalse(hasFatalError);
    //        assertNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
    //        verifyNotInJobUpdate(jobUpdateManager);
    //        assertEquals(checkpointCoordinator.getBaseInterval(), 100L);
    //    }

    //    @Test
    //    public void testUpdateJobConfigWithDisablePeriodicScheduleCheckpoint() throws Exception {
    //        // build one node JobGraph
    //        JobVertex source = new JobVertex("vertex1");
    //        source.setParallelism(5);
    //        source.setInvokableClass(AbstractInvokable.class);
    //        JobGraph jobGraph = JobGraphTestUtils.streamingJobGraph(source);
    //        CheckpointCoordinatorConfiguration.CheckpointCoordinatorConfigurationBuilder builder =
    //                CheckpointCoordinatorConfiguration.builder();
    //        builder.setCheckpointInterval(100L);
    //        jobGraph.setSnapshotSettings(
    //                new JobCheckpointingSettings(
    //                        builder.build(), null, TernaryBoolean.UNDEFINED, null, null));
    //
    //        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
    //        JobUpdateManager jobUpdateManager = createJobUpdateManager(jobGraph, scheduler, null);
    //
    //        // set update config
    //        Configuration configuration = new Configuration();
    //        configuration.set(JobUpdateOptions.CHECKPOINTING_INTERVAL, Duration.ofMillis(0));
    //
    //        // verify checkpointCoordinator before update
    //        CheckpointCoordinator checkpointCoordinator =
    //                scheduler.getExecutionGraph().getCheckpointCoordinator();
    //        assertNotNull(checkpointCoordinator);
    //        assertEquals(checkpointCoordinator.getBaseInterval(), 100L);
    //
    //        // trigger config update
    //        triggerConfigUpdateAndWaitUntilJobUpdateInStatus(
    //                configuration,
    //                NONE,
    //                jobUpdateManager,
    //                JobUpdateStatus.COMPLETED,
    //                jobGraphWriter,
    //                jobGraph.getJobID());
    //
    //        // verify the result
    //        assertFalse(hasFatalError);
    //        assertNotNull(jobGraphWriter.recoverJobGraph(jobGraph.getJobID()));
    //        verifyNotInJobUpdate(jobUpdateManager);
    //        assertEquals(checkpointCoordinator.getBaseInterval(), Long.MAX_VALUE);
    //        assertFalse(checkpointCoordinator.isPeriodicCheckpointingConfigured());
    //    }

    @Test
    public void testNotifyAllTasksRunning() throws Exception {
        // build one node JobGraph
        JobGraph jobGraph = createSingleVertexJobGraph(5);
        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
        JobUpdateManager jobUpdateManager =
                createJobUpdateManager(
                        jobGraph,
                        scheduler,
                        TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
                                5, gateway, taskManagerLocation));
        ExecutionGraph eg = scheduler.getExecutionGraph();
        assertExecutionGraphCorrect(eg, jobGraph);
        // Trigger job update and wait completed
        triggerUpdateAndWaitUntilJobUpdateInStatus(
                1, NONE, jobUpdateManager, JobUpdateStatus.COMPLETED, jobGraph.getJobID());
        Metric metric = metricMap.get(MetricNames.JOB_UPDATE_END_TO_END_TIME);
        assertEquals(metric.getMetricType(), MetricType.GAUGE);
        Gauge<Long> gauge = (Gauge<Long>) metric;
        assertEquals(0L, gauge.getValue().longValue());
        // transition to running
        ExecutionAttemptID attemptId = getSingleAttemptId(newScheduler);
        assertTrue(
                newScheduler.updateTaskExecutionState(
                        new TaskExecutionState(attemptId, ExecutionState.INITIALIZING)));
        assertTrue(
                newScheduler.updateTaskExecutionState(
                        new TaskExecutionState(attemptId, ExecutionState.RUNNING)));
        assertNotEquals(0L, gauge.getValue().longValue());
        Object endToEndUpdateTime = gauge.getValue();
        // transition to failed and restart
        assertTrue(
                newScheduler.updateTaskExecutionState(
                        new TaskExecutionState(attemptId, ExecutionState.FAILED)));
        taskRestartExecutor.triggerScheduledTasks();
        attemptId = getSingleAttemptId(newScheduler);
        assertTrue(
                newScheduler.updateTaskExecutionState(
                        new TaskExecutionState(attemptId, ExecutionState.INITIALIZING)));
        assertTrue(
                newScheduler.updateTaskExecutionState(
                        new TaskExecutionState(attemptId, ExecutionState.RUNNING)));
        assertEquals(endToEndUpdateTime, gauge.getValue());
        // transition to finish
        assertTrue(
                newScheduler.updateTaskExecutionState(
                        new TaskExecutionState(attemptId, ExecutionState.FINISHED)));
        assertEquals(endToEndUpdateTime, gauge.getValue());
    }

    //    @Test
    //    public void testFailoverWithoutLazyRestoreAndRescalableStateStore() throws Exception {
    //        testFailoverWithoutLazyRestoreAndRescalableStateStoreInternal(false);
    //        testFailoverWithoutLazyRestoreAndRescalableStateStoreInternal(true);
    //    }
    //
    //    private void testFailoverWithoutLazyRestoreAndRescalableStateStoreInternal(
    //            boolean failoverAfterAllTaskRunning) throws Exception {
    //        // build one node JobGraph
    //        JobGraph jobGraph = createSingleVertexJobGraph(2);
    //        // The job will go through the following stages:
    //        // 1. Original job running
    //        // 2. Hot-update to 1 parallelism
    //        // 3. Fail and restart.
    //        List<TaskDeploymentDescriptor> tdds = new ArrayList<>();
    //        final CountDownLatch originalTaskSubmittedLatch = new CountDownLatch(2);
    //        final CountDownLatch taskSubmittedAfterUpdateLatch = new CountDownLatch(1);
    //        final CountDownLatch taskSubmittedAfterFailoverLatch = new CountDownLatch(1);
    //        gateway.setSubmitConsumer(
    //                tdd -> {
    //                    tdds.add(tdd);
    //                    if (originalTaskSubmittedLatch.getCount() > 0) {
    //                        originalTaskSubmittedLatch.countDown();
    //                    } else if (taskSubmittedAfterUpdateLatch.getCount() > 0) {
    //                        taskSubmittedAfterUpdateLatch.countDown();
    //                    } else {
    //                        taskSubmittedAfterFailoverLatch.countDown();
    //                    }
    //                });
    //
    //        DefaultScheduler scheduler = createSchedulerAndScheduling(jobGraph);
    //        JobUpdateManager jobUpdateManager =
    //                createJobUpdateManager(
    //                        jobGraph,
    //                        scheduler,
    //
    // TestingPhysicalSlotProvider.createWithLimitedAmountOfPhysicalSlotsForUpdate(
    //                                1, gateway, taskManagerLocation));
    //
    //        // Trigger job update and wait completed
    //        originalTaskSubmittedLatch.await();
    //        triggerUpdateAndWaitUntilJobUpdateInStatus(
    //                1, NONE, jobUpdateManager, JobUpdateStatus.COMPLETED, jobGraph.getJobID());
    //
    //        // Verify if the new JobGraph is working
    //        assertNotNull(newScheduler);
    //        ExecutionGraph eg2 = newScheduler.getExecutionGraph();
    //        verifyNewJobGraphIsWorking(eg2, 1);
    //
    //        // Verify tdd
    //        taskSubmittedAfterUpdateLatch.await();
    //        assertEquals(tdds.size(), 3);
    //        assertFalse(tdds.get(0).isLazyRestoreTaskState());
    //        assertFalse(tdds.get(1).isLazyRestoreTaskState());
    //        assertTrue(tdds.get(2).isLazyRestoreTaskState());
    //
    //        assertFalse(tdds.get(0).useRescalableTaskLocalStateStore());
    //        assertFalse(tdds.get(1).useRescalableTaskLocalStateStore());
    //        assertTrue(tdds.get(2).useRescalableTaskLocalStateStore());
    //
    //        verifyNotInJobUpdate(jobUpdateManager);
    //
    //        ExecutionAttemptID attemptId = getSingleAttemptId(newScheduler);
    //        if (failoverAfterAllTaskRunning) {
    //            // transition to running
    //            assertTrue(
    //                    newScheduler.updateTaskExecutionState(
    //                            new TaskExecutionState(attemptId, ExecutionState.INITIALIZING)));
    //            assertTrue(
    //                    newScheduler.updateTaskExecutionState(
    //                            new TaskExecutionState(attemptId, ExecutionState.RUNNING)));
    //        }
    //
    //        // transition to failed and restart
    //        assertTrue(
    //                newScheduler.updateTaskExecutionState(
    //                        new TaskExecutionState(attemptId, ExecutionState.FAILED)));
    //        taskRestartExecutor.triggerScheduledTasks();
    //        attemptId = getSingleAttemptId(newScheduler);
    //        assertTrue(
    //                newScheduler.updateTaskExecutionState(
    //                        new TaskExecutionState(attemptId, ExecutionState.INITIALIZING)));
    //        assertTrue(
    //                newScheduler.updateTaskExecutionState(
    //                        new TaskExecutionState(attemptId, ExecutionState.RUNNING)));
    //
    //        // Verify tdd
    //        taskSubmittedAfterFailoverLatch.await();
    //        assertFalse(tdds.get(3).isLazyRestoreTaskState());
    //        assertFalse(tdds.get(3).useRescalableTaskLocalStateStore());
    //    }

    private ExecutionAttemptID getSingleAttemptId(SchedulerBase scheduler) {
        Set<ExecutionAttemptID> attemptIdSet =
                scheduler.getExecutionGraph().getRegisteredExecutions().keySet();
        assertEquals(1, attemptIdSet.size());
        for (ExecutionAttemptID executionAttemptID : attemptIdSet) {
            return executionAttemptID;
        }
        return null;
    }

    private JobUpdateManager createJobUpdateManager(
            JobGraph jobGraph, SchedulerNG scheduler, TestingPhysicalSlotProvider provider) {
        return new JobUpdateManager(
                jobGraph,
                scheduler,
                new TestingJobUpdateContext(
                        provider, Collections.singleton(taskManagerLocation.getResourceID()))) {
            @Override
            boolean isRestoredFromPreviousCheckpoint(
                    DefaultScheduler newScheduler, DefaultScheduler oldScheduler) {
                // to allow lazy restore
                return true;
            }
        };
    }

    private void triggerReplaceJobAndWaitUntilJobUpdateInStatus(
            JobGraph newJobGraph,
            JobUpdateManager jobUpdateManager,
            JobUpdateStatus targetStatus,
            JobID jobId)
            throws Exception {
        assertNotNull(targetStatus);
        assertNotNull(jobUpdateManager);
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobGraphReplaceAction(newJobGraph));
        Configuration config = new Configuration();
        config.set(
                JobUpdateOptions.HOT_UPDATE_TRIGGER_CHECKPOINT,
                JobUpdateOptions.CheckpointTriggerType.NONE);

        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom", "reason", jobId, actions, Collections.emptyList(), config);
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);

        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, targetStatus);
    }

    private void triggerConfigUpdateAndWaitUntilJobUpdateInStatus(
            Configuration configuration,
            JobUpdateOptions.CheckpointTriggerType checkpointTriggerType,
            JobUpdateManager jobUpdateManager,
            JobUpdateStatus targetStatus,
            JobGraphWriter jobGraphWriter,
            JobID jobId)
            throws Exception {
        assertNotNull(targetStatus);
        assertNotNull(jobUpdateManager);
        CompletableFuture<Integer> updateJobFuture =
                updateJobConfig(
                        configuration,
                        checkpointTriggerType,
                        jobUpdateManager,
                        jobGraphWriter,
                        jobId);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, targetStatus);
        if (targetStatus.equals(JobUpdateStatus.COMPLETED)) {
            CompletableFuture<Collection<JobUpdateActionsAndStatus>> allJobUpdateActions =
                    jobUpdateManager.getAllJobUpdateActions();
            assertEquals(allJobUpdateActions.get().size(), 1);
            assertTrue(allJobUpdateActions.get().contains(updateStatus.get()));
        }
    }

    private CompletableFuture<Integer> updateJobConfig(
            Configuration configuration,
            JobUpdateOptions.CheckpointTriggerType checkpointType,
            JobUpdateManager jobUpdateManager,
            JobGraphWriter jobGraphWriter,
            JobID jobId) {
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobConfigUpdateAction(configuration.toMap()));
        Configuration config = new Configuration();
        config.set(JobUpdateOptions.HOT_UPDATE_TRIGGER_CHECKPOINT, checkpointType);
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom", "reason", jobId, actions, Collections.emptyList(), config);
        return jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
    }

    private JobGraph createSingleVertexJobGraph(int parallelism) {
        JobVertex source = new JobVertex("vertex1");
        source.setParallelism(parallelism);
        source.setInvokableClass(AbstractInvokable.class);
        JobGraph jobGraph =
                JobGraphBuilder.newStreamingJobGraphBuilder()
                        .addJobVertices(Arrays.asList(source))
                        .setJobEdgePartitionerUpdater(
                                ((jobVertex, configuration, userCodeClassLoader) -> {}))
                        .build();
        SchedulerTestingUtils.enableCheckpointing(jobGraph);
        return jobGraph;
    }

    private void assertExecutionGraphCorrect(ExecutionGraph eg, JobGraph jobGraph) {
        List<ExecutionJobVertex> vertices = new ArrayList<>(eg.getAllVertices().values());
        assertEquals(vertices.size(), 1);
        assertEquals(
                vertices.get(0).getParallelism(),
                jobGraph.getVerticesSortedTopologicallyFromSources().get(0).getParallelism());
        assertEquals(
                vertices.get(0).getJobVertexId(),
                jobGraph.getVerticesSortedTopologicallyFromSources().get(0).getID());
    }

    private CompletableFuture<JobUpdateActionsAndStatus> triggerUpdateAndWaitUntilJobUpdateInStatus(
            int newParallelism,
            JobUpdateOptions.CheckpointTriggerType checkpointTriggerType,
            JobUpdateManager jobUpdateManager,
            JobUpdateStatus targetStatus,
            JobID jobId)
            throws Exception {
        assertNotNull(targetStatus);
        assertNotNull(jobUpdateManager);
        List<JobUpdateAction> actions = new ArrayList<>();
        actions.add(new JobRescaleAction(newParallelism, new HashSet<>()));
        Configuration config = new Configuration();
        config.set(JobUpdateOptions.HOT_UPDATE_TRIGGER_CHECKPOINT, checkpointTriggerType);
        JobUpdateActions jobUpdateActions =
                new JobUpdateActions(
                        "requestFrom", "reason", jobId, actions, Collections.emptyList(), config);
        CompletableFuture<Integer> updateJobFuture =
                jobUpdateManager.updateJob(jobGraphWriter, jobUpdateActions, false, 0);
        int requestId = updateJobFuture.get();
        CompletableFuture<JobUpdateActionsAndStatus> updateStatus =
                jobUpdateManager.getJobUpdateActions(requestId);
        waitUntilJobUpdateInStatus(updateStatus, targetStatus);
        if (targetStatus.equals(JobUpdateStatus.COMPLETED)) {
            CompletableFuture<Collection<JobUpdateActionsAndStatus>> allJobUpdateActions =
                    jobUpdateManager.getAllJobUpdateActions();
            assertEquals(allJobUpdateActions.get().size(), 1);
            assertTrue(allJobUpdateActions.get().contains(updateStatus.get()));
        }
        return updateStatus;
    }

    private void waitUntilJobUpdateInStatus(
            CompletableFuture<JobUpdateActionsAndStatus> updateStatus, JobUpdateStatus targetStatus)
            throws ExecutionException, InterruptedException {
        final Deadline deadline =
                Deadline.fromNow(Duration.ofMillis(testingTimeout.toMilliseconds()));
        do {
            if (updateStatus.get().getStatus().equals(JobUpdateStatus.IN_PROGRESS)) {
                try {
                    Thread.sleep(2L);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
        } while (!updateStatus.get().getStatus().equals(targetStatus) && deadline.hasTimeLeft());
    }

    private DefaultScheduler createSchedulerAndScheduling(JobGraph jobGraph) throws Exception {
        DefaultScheduler scheduler =
                new DefaultSchedulerBuilder(
                                jobGraph, mainThreadExecutor, EXECUTOR_RESOURCE.getExecutor())
                        .setExecutionSlotAllocatorFactory(
                                SchedulerTestingUtils.newSlotSharingExecutionSlotAllocatorFactory(
                                        TestingPhysicalSlotProvider.createWithInfiniteSlotCreation(
                                                gateway)))
                        .buildForUpdate(triggerCheckpointFuture, checkpointIDCounter);
        gateway.setCancelConsumer(
                id ->
                        scheduler.updateTaskExecutionState(
                                new TaskExecutionState(id, ExecutionState.CANCELED)));
        scheduler.startScheduling();
        return scheduler;
    }

    private DefaultScheduler createScheduler(JobGraph jobGraph, PhysicalSlotProvider provider)
            throws Exception {
        return new DefaultSchedulerBuilder(
                        jobGraph, mainThreadExecutor, EXECUTOR_RESOURCE.getExecutor())
                .setExecutionSlotAllocatorFactory(
                        SchedulerTestingUtils.newSlotSharingExecutionSlotAllocatorFactory(provider))
                .setRestartBackoffTimeStrategy(
                        new TestRestartBackoffTimeStrategy(true, Long.MAX_VALUE))
                .setDelayExecutor(taskRestartExecutor)
                .buildForUpdate(triggerCheckpointFuture, checkpointIDCounter);
    }

    private void verifyNewJobGraphIsWorking(ExecutionGraph eg, int newParallelism) {
        List<ExecutionJobVertex> vertices = new ArrayList<>(eg.getAllVertices().values());
        assertEquals(vertices.size(), 1);
        assertEquals(vertices.get(0).getParallelism(), newParallelism);
        assertEquals(
                vertices.get(0).getJobVertexId(),
                newJobGraph.getVerticesSortedTopologicallyFromSources().get(0).getID());
    }

    private void verifyNotInJobUpdate(JobUpdateManager jobUpdateManager) {
        assertFalse(jobUpdateManager.isInJobUpdate());
    }

    private class TestingJobUpdateContext implements JobUpdateContext {

        private final TestingPhysicalSlotProvider provider;

        private final Map<ResourceID, Set<AllocationID>> candidateTaskManagers;

        private final Configuration configuration = new Configuration();

        private TestingJobUpdateContext(
                TestingPhysicalSlotProvider provider, Set<ResourceID> candidateTaskManagers) {
            this.provider = provider;
            this.candidateTaskManagers =
                    candidateTaskManagers.stream()
                            .collect(Collectors.toMap(id -> id, id -> new HashSet<>()));
            configuration.set(LOCAL_RECOVERY, true);
        }

        @Override
        public JobManagerJobMetricGroupFactory getJobManagerJobMetricGroupFactory() {
            return UnregisteredJobManagerJobMetricGroupFactory.INSTANCE;
        }

        @Override
        public JobManagerJobMetricGroup getJobManagerJobMetricGroup() {
            return metricGroup;
        }

        @Override
        public Configuration getConfiguration() {
            return configuration;
        }

        @Override
        public ComponentMainThreadExecutor getMainThreadExecutor() {
            return mainThreadExecutor;
        }

        @Override
        public SchedulerNG createScheduler(
                JobGraph jobGraph,
                ExecutionDeploymentTracker tracker,
                JobManagerJobMetricGroup group,
                JobStatusListener listener)
                throws Exception {
            return JobUpdateManagerTest.this.createScheduler(jobGraph, provider);
        }

        @Override
        public CompletableFuture<Acknowledge> disconnectAndReleaseTaskManagers(
                ResourceCounter resourceToRelease,
                Set<ResourceID> taskManagersToReserve,
                Exception cause) {
            hasDisconnectedAndReleasedTaskManagers = true;
            return CompletableFuture.completedFuture(Acknowledge.get());
        }

        @Override
        public TaskManagerReservationInfo getCandidateAvailableTaskManagerAfterReleaseResources(
                ResourceCounter resourceToRelease) {
            hasAssignedPreferredLocations = true;
            return new TaskManagerReservationInfo(candidateTaskManagers, new HashMap<>(), 0);
        }

        @Override
        public void handleJobMasterError(Throwable throwable) {
            hasFatalError = true;
        }

        @Override
        public void updateJobGraphAndScheduler(
                JobGraph jobGraph,
                SchedulerNG scheduler,
                JobManagerJobMetricGroup group,
                ExecutionDeploymentTracker tracker,
                JobMaster.JobManagerJobStatusListener listener) {
            JobUpdateManagerTest.this.newScheduler = (SchedulerBase) scheduler;
            JobUpdateManagerTest.this.newJobGraph = jobGraph;
        }

        @Override
        public void updateJobGraph(JobGraph jobGraph) {
            JobUpdateManagerTest.this.newJobGraph = jobGraph;
        }

        @Override
        public JobMaster.JobManagerJobStatusListener createNewJobStatusListener() {
            return null;
        }

        @Override
        public void notifyExpectedWorkerCount(int expectedWorkerCount) {
            // no-op in tests; override if verification is needed
        }

        @Override
        public ClassLoader getUserClassLoader() {
            return getClass().getClassLoader();
        }
    }
}
