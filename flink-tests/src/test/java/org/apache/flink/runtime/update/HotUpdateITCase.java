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

package org.apache.flink.runtime.update;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.operators.SlotSharingGroup;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.ClusterOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.executiongraph.AccessExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.AccessExecutionVertex;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionGraph;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.rest.messages.EmptyMessageParameters;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.job.update.JobBatchUpdateHeaders;
import org.apache.flink.runtime.rest.messages.job.update.JobBatchUpdateRequest;
import org.apache.flink.runtime.rest.messages.job.update.JobConfigUpdateRequestV2;
import org.apache.flink.runtime.rest.messages.job.update.JobRescaleRequestV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestAndStatusV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestAndStatusV2Headers;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestStatus;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateResponseV2;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateStatusMessageParametersV2;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.runtime.zookeeper.ZooKeeperTestEnvironment;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.ExecutionCheckpointingOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.streaming.api.functions.source.ParallelSourceFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.test.util.MiniClusterWithClientResource;
import org.apache.flink.testutils.junit.extensions.parameterized.Parameter;
import org.apache.flink.testutils.junit.extensions.parameterized.ParameterizedTestExtension;
import org.apache.flink.testutils.junit.extensions.parameterized.Parameters;
import org.apache.flink.util.SerializedThrowable;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import static org.apache.flink.configuration.CheckpointingOptions.CHECKPOINTS_DIRECTORY;
import static org.apache.flink.configuration.CheckpointingOptions.CHECKPOINT_STORAGE;
import static org.apache.flink.configuration.StateBackendOptions.STATE_BACKEND;
import static org.apache.flink.runtime.testutils.CommonTestUtils.waitForAllTaskRunning;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for hot-update. */
@ExtendWith(ParameterizedTestExtension.class)
public class HotUpdateITCase {

    private static final int NUM_TASK_MANAGERS = 20;
    private static final int NUM_SLOTS_PER_TASK_MANAGER = 1;
    private static final int PARALLELISM = NUM_SLOTS_PER_TASK_MANAGER * NUM_TASK_MANAGERS / 2;
    private static ZooKeeperTestEnvironment zooKeeper;
    private static Configuration config;
    @TempDir private static java.nio.file.Path tmpDir;
    @Parameter public boolean isJobWithNewSource;
    private MiniClusterWithClientResource cluster;

    @Parameters(name = "isJobWithNewSource-{0}")
    public static Collection<Boolean> parameters() {
        return Arrays.asList(true, false);
    }

    @BeforeEach
    public void setupFlinkCluster() throws Exception {
        zooKeeper = new ZooKeeperTestEnvironment(1);
        config = new Configuration();
        config.setString(HighAvailabilityOptions.HA_MODE, "ZOOKEEPER");
        config.setString(HighAvailabilityOptions.HA_ZOOKEEPER_QUORUM, zooKeeper.getConnectString());
        config.setString(
                HighAvailabilityOptions.HA_STORAGE_PATH,
                tmpDir.resolve("zk_path").toUri().toString());
        config.set(ExecutionCheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofMinutes(5));
        config.set(CHECKPOINT_STORAGE, "filesystem");
        config.set(CHECKPOINTS_DIRECTORY, tmpDir.resolve("cp_path").toUri().toString());
        config.set(STATE_BACKEND, "hashmap");
        config.setString(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        config.set(
                RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(0L));
        config.set(PipelineOptions.OPERATOR_CHAINING, false);
        config.set(CheckpointingOptions.LOCAL_RECOVERY, true);
        config.set(ClusterOptions.ENABLE_FINE_GRAINED_RESOURCE_MANAGEMENT, true);
        // avoid trigger periodic checkpoint
        config.set(
                ExecutionCheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS,
                Duration.ofMinutes(100));
        config.set(ExecutionCheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofMinutes(100));

        cluster =
                new MiniClusterWithClientResource(
                        new MiniClusterResourceConfiguration.Builder()
                                .setConfiguration(config)
                                .setNumberTaskManagers(NUM_TASK_MANAGERS)
                                .setNumberSlotsPerTaskManager(NUM_SLOTS_PER_TASK_MANAGER)
                                .build());
        cluster.before();
    }

    @AfterEach
    public void after() throws Exception {
        cluster.after();

        // to avoid minicluster could not be shutdown properly
        if (zooKeeper != null) {
            zooKeeper.shutdown();
            zooKeeper = null;
        }
    }

    private JobGraph createJobGraph() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(PARALLELISM);
        if (isJobWithNewSource) {
            env.fromSequence(0, Long.MAX_VALUE)
                    .keyBy(value -> value)
                    .window(TumblingProcessingTimeWindows.of(Time.milliseconds(10)))
                    .sum(0)
                    .keyBy(value -> value)
                    .addSink(new DiscardingSink<>());
        } else {
            env.addSource(new InfiniteTestSource())
                    .keyBy(value -> value)
                    .window(TumblingProcessingTimeWindows.of(Time.milliseconds(10)))
                    .sum(0)
                    .keyBy(value -> value)
                    .addSink(new DiscardingSink<>());
        }
        return env.getStreamGraph().getJobGraph();
    }

    private JobGraph createFineGrainedResourceJobGraph() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(PARALLELISM);
        SlotSharingGroup ssg1 =
                SlotSharingGroup.newBuilder("ssg1")
                        .setCpuCores(0.2)
                        .setTaskHeapMemoryMB(20)
                        .build();
        SlotSharingGroup ssg2 =
                SlotSharingGroup.newBuilder("ssg2")
                        .setCpuCores(0.2)
                        .setTaskHeapMemoryMB(20)
                        .build();
        if (isJobWithNewSource) {
            env.fromSequence(0, Long.MAX_VALUE)
                    .slotSharingGroup(ssg1)
                    .keyBy(value -> value)
                    .window(TumblingProcessingTimeWindows.of(Time.milliseconds(10)))
                    .sum(0)
                    .keyBy(value -> value)
                    .addSink(new DiscardingSink<>())
                    .slotSharingGroup(ssg2);
        } else {
            env.addSource(new InfiniteTestSource())
                    .slotSharingGroup(ssg1)
                    .keyBy(value -> value)
                    .window(TumblingProcessingTimeWindows.of(Time.milliseconds(10)))
                    .sum(0)
                    .keyBy(value -> value)
                    .addSink(new DiscardingSink<>())
                    .slotSharingGroup(ssg2);
        }
        return env.getStreamGraph().getJobGraph();
    }

    protected void executeJobAndWaitAllTasksRunning(JobGraph jobGraph) throws Exception {
        MiniCluster miniCluster = cluster.getMiniCluster();
        miniCluster.submitJob(jobGraph).get();
        waitForAllTaskRunning(miniCluster, jobGraph.getJobID(), true);
    }

    @TestTemplate
    void testBatchUpdate() throws Exception {
        JobGraph jobGraph = createJobGraph();
        executeJobAndWaitAllTasksRunning(jobGraph);

        // trigger update
        int targetParallelism = PARALLELISM * 2;
        Map<String, String> config = new HashMap<>();
        config.put("execution.checkpointing.interval", "5min");
        config.put("execution.checkpointing.timeout", "6min");
        config.put("execution.checkpointing.min-pause", "7min");
        JobConfigUpdateRequestV2 jobConfigUpdateRequest = new JobConfigUpdateRequestV2(config);
        JobRescaleRequestV2 rescaleRequest = new JobRescaleRequestV2(targetParallelism, null);
        List<JobUpdateRequestV2> requests = new ArrayList<>();
        requests.add(jobConfigUpdateRequest);
        requests.add(rescaleRequest);
        JobBatchUpdateRequest batchUpdateRequest =
                new JobBatchUpdateRequest(
                        "requestFrom",
                        "reason",
                        requests,
                        jobGraph.getJobID().toString(),
                        Collections.singletonMap("trigger-checkpoint", "FORCED"));

        RestClusterClient<?> restClusterClient = cluster.getRestClusterClient();
        JobUpdateResponseV2 response =
                restClusterClient
                        .sendRequest(
                                JobBatchUpdateHeaders.getInstance(),
                                EmptyMessageParameters.getInstance(),
                                batchUpdateRequest)
                        .get();

        assertThat(response.getRequestStatus()).isEqualTo(JobUpdateRequestStatus.SUCCEEDED);

        // Query and verify the job update status
        int requestId = response.getRequestId();
        JobUpdateStatusMessageParametersV2 updateStatusMessageParameters =
                JobUpdateRequestAndStatusV2Headers.getInstance().getUnresolvedMessageParameters();
        updateStatusMessageParameters.jobUpdateRequestIdFilterParameter.resolve(
                Collections.singletonList(requestId));

        // wait hot-update completed.
        JobUpdateRequestAndStatusV2 status;
        do {
            status =
                    restClusterClient
                            .sendRequest(
                                    JobUpdateRequestAndStatusV2Headers.getInstance(),
                                    updateStatusMessageParameters,
                                    EmptyRequestBody.getInstance())
                            .get();
            Thread.sleep(10);
        } while (status.getStatus().equals(JobUpdateStatus.IN_PROGRESS.name()));
        assertThat(status.getStatus()).isEqualTo(JobUpdateStatus.COMPLETED.toString());

        waitForAllTaskRunning(cluster.getMiniCluster(), jobGraph.getJobID(), true);

        AccessExecutionGraph executionGraph = getExecutionGraph(jobGraph.getJobID());
        // the new job should not occur failOver
        assertThat(executionGraph.getFailureInfo()).isNull();
        // verify the result
        assertThat(
                        executionGraph
                                .getCheckpointStatsSnapshot()
                                .getLatestRestoredCheckpoint()
                                .getCheckpointId())
                .isEqualTo(1L);

        assertThat(executionGraph.getAllVertices().values())
                .allMatch(vertex -> vertex.getParallelism() == PARALLELISM * 2);

        // TODO currently we do not support update checkpoint config via this way
        //
        // assertThat(executionGraph.getCheckpointCoordinatorConfiguration().getCheckpointInterval())
        //                .isEqualTo(Duration.ofMinutes(5).toMillis());
        //
        // assertThat(executionGraph.getCheckpointCoordinatorConfiguration().getCheckpointTimeout())
        //                .isEqualTo(Duration.ofMinutes(6).toMillis());
        //        assertThat(
        //                        executionGraph
        //                                .getCheckpointCoordinatorConfiguration()
        //                                .getMinPauseBetweenCheckpoints())
        //                .isEqualTo(Duration.ofMinutes(7).toMillis());
    }

    @TestTemplate
    void testUpdateAndTriggerStopWithSavepoint() throws Exception {
        JobGraph jobGraph = createJobGraph();
        executeJobAndWaitAllTasksRunning(jobGraph);

        // trigger update
        // this target parallelism is larger than slots so it will be held until the pre-allocation
        // timeout
        int targetParallelism = PARALLELISM * 10;
        JobRescaleRequestV2 rescaleRequest = new JobRescaleRequestV2(targetParallelism, null);
        List<JobUpdateRequestV2> requests = new ArrayList<>();
        requests.add(rescaleRequest);
        JobBatchUpdateRequest batchUpdateRequest =
                new JobBatchUpdateRequest(
                        "requestFrom",
                        "reason",
                        requests,
                        jobGraph.getJobID().toString(),
                        Collections.singletonMap("trigger-checkpoint", "FORCED"));

        RestClusterClient<?> restClusterClient = cluster.getRestClusterClient();
        JobUpdateResponseV2 response =
                restClusterClient
                        .sendRequest(
                                JobBatchUpdateHeaders.getInstance(),
                                EmptyMessageParameters.getInstance(),
                                batchUpdateRequest)
                        .get();

        assertThat(response.getRequestStatus()).isEqualTo(JobUpdateRequestStatus.SUCCEEDED);

        // trigger savepoint, expected failed
        CompletableFuture<String> stopWithSavepoint =
                restClusterClient.stopWithSavepoint(
                        jobGraph.getJobID(),
                        true,
                        tmpDir.resolve("sp_path").toUri().toString(),
                        SavepointFormatType.DEFAULT);
        assertThat(stopWithSavepoint).failsWithin(Duration.ofMinutes(5L));
        try {
            stopWithSavepoint.get();
        } catch (ExecutionException e) {
            assertThat(e.getCause().getCause()).isInstanceOf(SerializedThrowable.class);

            SerializedThrowable cause = (SerializedThrowable) e.getCause().getCause();
            assertThat(cause.getOriginalErrorClassName())
                    .isEqualTo("java.lang.IllegalStateException");
            assertThat(cause.getMessage()).contains("JobMaster is updating");
        }
    }

    @Test
    void testTriggerStopWithSavepointAndUpdate() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(PARALLELISM);
        env.addSource(new SnapshotHoldingTestSource())
                .keyBy(value -> value)
                .window(TumblingProcessingTimeWindows.of(Time.milliseconds(10)))
                .sum(0)
                .keyBy(value -> value)
                .addSink(new DiscardingSink<>());

        JobGraph jobGraph = env.getStreamGraph().getJobGraph();
        executeJobAndWaitAllTasksRunning(jobGraph);

        RestClusterClient<?> restClusterClient = cluster.getRestClusterClient();
        // trigger savepoint, which will be held by SnapshotHoldingTestSource
        restClusterClient.stopWithSavepoint(
                jobGraph.getJobID(),
                true,
                tmpDir.resolve("sp_path").toUri().toString(),
                SavepointFormatType.DEFAULT);

        // trigger update
        int targetParallelism = PARALLELISM * 2;
        JobRescaleRequestV2 rescaleRequest = new JobRescaleRequestV2(targetParallelism, null);
        List<JobUpdateRequestV2> requests = new ArrayList<>();
        requests.add(rescaleRequest);
        JobBatchUpdateRequest batchUpdateRequest =
                new JobBatchUpdateRequest(
                        "requestFrom",
                        "reason",
                        requests,
                        jobGraph.getJobID().toString(),
                        Collections.singletonMap("trigger-checkpoint", "FORCED"));

        JobUpdateResponseV2 response =
                restClusterClient
                        .sendRequest(
                                JobBatchUpdateHeaders.getInstance(),
                                EmptyMessageParameters.getInstance(),
                                batchUpdateRequest)
                        .get();

        assertThat(response.getRequestStatus()).isEqualTo(JobUpdateRequestStatus.REJECTED);
        assertThat(response.getRejectionReason())
                .isEqualTo(JobUpdateRequestRejectionType.INVALID_JOB_STATUS);
        assertThat(response.getRejectionCause())
                .contains(
                        "Could not trigger hot update because the scheduler is under stopping with savepoint.");
    }

    @TestTemplate
    void testUpdateFineGrainedJob() throws Exception {
        JobGraph jobGraph = createFineGrainedResourceJobGraph();
        JobVertex source = jobGraph.getVerticesSortedTopologicallyFromSources().get(0);
        executeJobAndWaitAllTasksRunning(jobGraph);

        // trigger update
        int globalParallelism = PARALLELISM / 2;
        int sourceParallelism = PARALLELISM / 3;
        Map<String, String> config = new HashMap<>();
        config.put("execution.checkpointing.interval", "5min");
        config.put("execution.checkpointing.timeout", "6min");
        config.put("execution.checkpointing.min-pause", "7min");
        JobConfigUpdateRequestV2 jobConfigUpdateRequest = new JobConfigUpdateRequestV2(config);
        JobRescaleRequestV2 rescaleRequest =
                new JobRescaleRequestV2(
                        globalParallelism,
                        Collections.singletonMap(source.getID().toHexString(), sourceParallelism));
        List<JobUpdateRequestV2> requests = new ArrayList<>();
        requests.add(jobConfigUpdateRequest);
        requests.add(rescaleRequest);
        JobBatchUpdateRequest batchUpdateRequest =
                new JobBatchUpdateRequest(
                        "requestFrom",
                        "reason",
                        requests,
                        jobGraph.getJobID().toString(),
                        Collections.singletonMap("trigger-checkpoint", "FORCED"));

        RestClusterClient<?> restClusterClient = cluster.getRestClusterClient();
        JobUpdateResponseV2 response =
                restClusterClient
                        .sendRequest(
                                JobBatchUpdateHeaders.getInstance(),
                                EmptyMessageParameters.getInstance(),
                                batchUpdateRequest)
                        .get();

        assertThat(response.getRequestStatus()).isEqualTo(JobUpdateRequestStatus.SUCCEEDED);

        // Query and verify the job update status
        int requestId = response.getRequestId();
        JobUpdateStatusMessageParametersV2 updateStatusMessageParameters =
                JobUpdateRequestAndStatusV2Headers.getInstance().getUnresolvedMessageParameters();
        updateStatusMessageParameters.jobUpdateRequestIdFilterParameter.resolve(
                Collections.singletonList(requestId));

        // wait hot-update completed.
        JobUpdateRequestAndStatusV2 status;
        do {
            status =
                    restClusterClient
                            .sendRequest(
                                    JobUpdateRequestAndStatusV2Headers.getInstance(),
                                    updateStatusMessageParameters,
                                    EmptyRequestBody.getInstance())
                            .get();
            Thread.sleep(10);
        } while (status.getStatus().equals(JobUpdateStatus.IN_PROGRESS.name()));
        assertThat(status.getStatus()).isEqualTo(JobUpdateStatus.COMPLETED.toString());

        waitForAllTaskRunning(cluster.getMiniCluster(), jobGraph.getJobID(), true);

        AccessExecutionGraph executionGraph = getExecutionGraph(jobGraph.getJobID());
        // the new job should not occur failOver
        assertThat(executionGraph.getFailureInfo()).isNull();
        // verify the result
        assertThat(
                        executionGraph
                                .getCheckpointStatsSnapshot()
                                .getLatestRestoredCheckpoint()
                                .getCheckpointId())
                .isEqualTo(1L);

        for (AccessExecutionJobVertex vertex : executionGraph.getAllVertices().values()) {
            if (vertex.getJobVertexId().equals(source.getID())) {
                assertThat(vertex.getParallelism()).isEqualTo(sourceParallelism);
            } else {
                assertThat(vertex.getParallelism()).isEqualTo(globalParallelism);
            }
        }
        // TODO currently we do not support update checkpoint config via this way
        //
        // assertThat(executionGraph.getCheckpointCoordinatorConfiguration().getCheckpointInterval())
        //                .isEqualTo(Duration.ofMinutes(5).toMillis());
        //
        // assertThat(executionGraph.getCheckpointCoordinatorConfiguration().getCheckpointTimeout())
        //                .isEqualTo(Duration.ofMinutes(6).toMillis());
        //        assertThat(
        //                        executionGraph
        //                                .getCheckpointCoordinatorConfiguration()
        //                                .getMinPauseBetweenCheckpoints())
        //                .isEqualTo(Duration.ofMinutes(7).toMillis());
    }

    @TestTemplate
    void testLocalRecoveryWithJobRescale() throws Exception {
        JobGraph jobGraph = createJobGraph();
        executeJobAndWaitAllTasksRunning(jobGraph);
        List<JobVertex> topologicallyFromSources =
                jobGraph.getVerticesSortedTopologicallyFromSources();
        JobVertexID windowVertexId =
                topologicallyFromSources.get(topologicallyFromSources.size() - 2).getID();
        Map<Integer, TaskManagerLocation> subtasksWithLocationsBeforeUpdate =
                fetchSubtasksWithLocations(jobGraph.getJobID(), windowVertexId);

        // trigger update
        int targetParallelism = PARALLELISM * 2;
        JobRescaleRequestV2 rescaleRequest = new JobRescaleRequestV2(targetParallelism, null);
        triggerAndWaitUpdateCompleted(jobGraph, rescaleRequest);

        // verify local recovery
        Map<Integer, TaskManagerLocation> subtasksWithLocationsAfterUpdate =
                fetchSubtasksWithLocations(jobGraph.getJobID(), windowVertexId);
        for (int i = 0; i < targetParallelism; i += 2) {
            assertThat(
                            subtasksWithLocationsAfterUpdate
                                            .get(i)
                                            .equals(subtasksWithLocationsBeforeUpdate.get(i / 2))
                                    || subtasksWithLocationsAfterUpdate
                                            .get(i + 1)
                                            .equals(subtasksWithLocationsBeforeUpdate.get(i / 2)))
                    .isTrue();
        }
    }

    @TestTemplate
    void testLocalRecoveryWithNonStateVertexRescale() throws Exception {
        JobGraph jobGraph = createJobGraph();
        executeJobAndWaitAllTasksRunning(jobGraph);
        List<JobVertex> topologicallyFromSources =
                jobGraph.getVerticesSortedTopologicallyFromSources();
        JobVertexID windowVertexId =
                topologicallyFromSources.get(topologicallyFromSources.size() - 2).getID();
        Map<Integer, TaskManagerLocation> subtasksWithLocationsBeforeUpdate =
                fetchSubtasksWithLocations(jobGraph.getJobID(), windowVertexId);

        // rescale sink which has no state
        int targetParallelism = PARALLELISM * 2;
        JobVertexID sinkId =
                topologicallyFromSources.get(topologicallyFromSources.size() - 1).getID();
        JobRescaleRequestV2 rescaleRequest =
                new JobRescaleRequestV2(
                        null, Collections.singletonMap(sinkId.toHexString(), targetParallelism));
        triggerAndWaitUpdateCompleted(jobGraph, rescaleRequest);

        // verify local recovery
        Map<Integer, TaskManagerLocation> subtasksWithLocationsAfterUpdate =
                fetchSubtasksWithLocations(jobGraph.getJobID(), windowVertexId);
        assertThat(subtasksWithLocationsAfterUpdate).isEqualTo(subtasksWithLocationsBeforeUpdate);
    }

    /**
     * This test verifies the behavior of local recovery when the current job is not restored from
     * the previous checkpoint.
     *
     * <p>It follows these steps:
     *
     * <ol>
     *   <li>Run job1.
     *   <li>Trigger a checkpoint before the update, allowing the new job (job2) to restore from the
     *       checkpoint created by job1.
     *   <li>Trigger an update with checkpointing enabled. The new job (job2) will be restored from
     *       the checkpoint created by job1.
     *   <li>Trigger an update without checkpointing. The new job (job3) will attempt to restore
     *       from the checkpoint created by job1.
     * </ol>
     */
    @TestTemplate
    void testLocalRecoveryWhenNotRestoredFromPreviousCheckpoint() throws Exception {
        JobGraph jobGraph = createJobGraph();
        executeJobAndWaitAllTasksRunning(jobGraph);

        // trigger update and trigger checkpoint
        triggerAndWaitUpdateCompleted(
                jobGraph, new JobRescaleRequestV2(PARALLELISM - 2, null), true);

        // trigger update and not trigger checkpoint
        triggerAndWaitUpdateCompleted(
                jobGraph, new JobRescaleRequestV2(PARALLELISM - 4, null), false);
    }

    private void triggerAndWaitUpdateCompleted(
            JobGraph jobGraph, JobRescaleRequestV2 rescaleRequest) throws Exception {
        triggerAndWaitUpdateCompleted(jobGraph, rescaleRequest, true);
    }

    private void triggerAndWaitUpdateCompleted(
            JobGraph jobGraph, JobRescaleRequestV2 rescaleRequest, boolean forceTriggerCheckpoint)
            throws Exception {
        List<JobUpdateRequestV2> requests = new ArrayList<>();
        requests.add(rescaleRequest);
        JobBatchUpdateRequest batchUpdateRequest =
                new JobBatchUpdateRequest(
                        "requestFrom",
                        "reason",
                        requests,
                        jobGraph.getJobID().toString(),
                        forceTriggerCheckpoint
                                ? Collections.singletonMap("trigger-checkpoint", "FORCED")
                                : Collections.emptyMap());

        RestClusterClient<?> restClusterClient = cluster.getRestClusterClient();
        JobUpdateResponseV2 response =
                restClusterClient
                        .sendRequest(
                                JobBatchUpdateHeaders.getInstance(),
                                EmptyMessageParameters.getInstance(),
                                batchUpdateRequest)
                        .get();

        assertThat(response.getRequestStatus()).isEqualTo(JobUpdateRequestStatus.SUCCEEDED);

        // Query and verify the job update status
        int requestId = response.getRequestId();
        JobUpdateStatusMessageParametersV2 updateStatusMessageParameters =
                JobUpdateRequestAndStatusV2Headers.getInstance().getUnresolvedMessageParameters();
        updateStatusMessageParameters.jobUpdateRequestIdFilterParameter.resolve(
                Collections.singletonList(requestId));

        // wait hot-update completed.
        JobUpdateRequestAndStatusV2 status;
        do {
            status =
                    restClusterClient
                            .sendRequest(
                                    JobUpdateRequestAndStatusV2Headers.getInstance(),
                                    updateStatusMessageParameters,
                                    EmptyRequestBody.getInstance())
                            .get();
            Thread.sleep(10);
        } while (status.getStatus().equals(JobUpdateStatus.IN_PROGRESS.name()));
        assertThat(status.getStatus()).isEqualTo(JobUpdateStatus.COMPLETED.toString());

        waitForAllTaskRunning(cluster.getMiniCluster(), jobGraph.getJobID(), true);
    }

    private Map<Integer, TaskManagerLocation> fetchSubtasksWithLocations(
            JobID jobId, JobVertexID vertexId) throws InterruptedException, ExecutionException {
        ArchivedExecutionGraph executionGraph =
                cluster.getMiniCluster().getArchivedExecutionGraph(jobId).get();
        AccessExecutionVertex[] taskVertices =
                executionGraph.getAllVertices().get(vertexId).getTaskVertices();
        return Arrays.stream(taskVertices)
                .collect(
                        Collectors.toMap(
                                AccessExecutionVertex::getParallelSubtaskIndex,
                                AccessExecutionVertex::getCurrentAssignedResourceLocation));
    }

    private AccessExecutionGraph getExecutionGraph(JobID jobId) throws Exception {
        return cluster.getMiniCluster().getExecutionGraph(jobId).get();
    }

    private static class SnapshotHoldingTestSource extends InfiniteTestSource
            implements CheckpointedFunction {

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            Thread.sleep(Long.MAX_VALUE);
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            // all good here
        }
    }

    private static class InfiniteTestSource implements ParallelSourceFunction<Integer> {
        private static final long serialVersionUID = 1L;
        private volatile boolean running = true;

        @Override
        public void run(SourceContext<Integer> ctx) throws Exception {
            while (running) {
                ctx.collect(1);
                Thread.sleep(10L);
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }
}
