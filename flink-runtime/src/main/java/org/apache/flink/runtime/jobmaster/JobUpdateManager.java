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

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.runtime.checkpoint.AbstractCheckpointStats;
import org.apache.flink.runtime.checkpoint.CheckpointCoordinator;
import org.apache.flink.runtime.checkpoint.CheckpointStatsHistory;
import org.apache.flink.runtime.checkpoint.CheckpointStatsSnapshot;
import org.apache.flink.runtime.checkpoint.CheckpointStatsStatus;
import org.apache.flink.runtime.checkpoint.RestoredCheckpointStats;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.executiongraph.DefaultExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.jobgraph.JobEdge;
import org.apache.flink.runtime.jobgraph.JobEdgePartitionerUpdater;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobType;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.tasks.CheckpointCoordinatorConfiguration;
import org.apache.flink.runtime.jobmanager.JobGraphWriter;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.jobmaster.factories.JobManagerJobMetricGroupFactory;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.metrics.groups.LazilyRegisteringJobManagerJobMetricGroup;
import org.apache.flink.runtime.scheduler.DefaultScheduler;
import org.apache.flink.runtime.scheduler.SchedulerNG;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.update.FailureSeverity;
import org.apache.flink.runtime.update.JobUpdateActions;
import org.apache.flink.runtime.update.JobUpdateActionsAndStatus;
import org.apache.flink.runtime.update.JobUpdateActionsStore;
import org.apache.flink.runtime.update.JobUpdateMetricsManager;
import org.apache.flink.runtime.update.JobUpdateOptions;
import org.apache.flink.runtime.update.JobUpdateRequestRejectionType;
import org.apache.flink.runtime.update.JobUpdateRequestType;
import org.apache.flink.runtime.update.JobUpdateStage;
import org.apache.flink.runtime.update.JobUpdateStatus;
import org.apache.flink.runtime.update.TaskManagerReservationInfo;
import org.apache.flink.runtime.util.KafkaSourceUtils;
import org.apache.flink.runtime.util.ResourceCounter;
import org.apache.flink.runtime.util.ResourceManagerUtils;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.FlinkExpectedException;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.concurrent.FutureUtils;

import org.apache.commons.collections.CollectionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;

import static org.apache.flink.configuration.CheckpointingOptions.LOCAL_RECOVERY;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/** The JobUpdateManager is responsible for job update request. */
class JobUpdateManager {

    private static final Logger log = LoggerFactory.getLogger(JobUpdateManager.class);

    private final JobManagerJobMetricGroupFactory jobMetricGroupFactory;

    private final JobUpdateMetricsManager jobUpdateMetricsManager;

    private final JobUpdateActionsStore jobUpdateActionStore;

    private final Configuration jobMasterConfiguration;
    private final JobUpdateContext context;
    private JobGraph jobGraph;
    private DefaultScheduler scheduler;
    private boolean inJobUpdate;
    private JobMaster.JobManagerJobStatusListener newJobStatusListener;
    private LazilyRegisteringJobManagerJobMetricGroup newJobManagerJobMetricGroup;
    private ExecutionDeploymentTracker newExecutionDeploymentTracker;

    JobUpdateManager(JobGraph jobGraph, SchedulerNG schedulerNG, JobUpdateContext context) {
        this.jobGraph = checkNotNull(jobGraph);
        this.scheduler = checkNotNull((DefaultScheduler) schedulerNG);
        this.inJobUpdate = false;
        this.context = checkNotNull(context);
        this.jobMasterConfiguration = checkNotNull(context.getConfiguration());
        this.jobMetricGroupFactory = checkNotNull(context.getJobManagerJobMetricGroupFactory());
        this.jobUpdateActionStore = new JobUpdateActionsStore();
        this.jobUpdateMetricsManager =
                new JobUpdateMetricsManager(
                        (id, duration) -> {
                            JobUpdateActionsAndStatus actionsAndStatus =
                                    jobUpdateActionStore.get(id);
                            if (actionsAndStatus != null) {
                                actionsAndStatus.setJobDowntimeDuration(duration);
                            } else {
                                log.warn(
                                        "Could not find the job update actions for request id {} to update downtime duration.",
                                        id);
                            }
                        });
        jobUpdateMetricsManager.registerMetrics(context.getJobManagerJobMetricGroup());
    }

    private static void shutDownCheckpointStore(DefaultScheduler newScheduler) throws Exception {
        // The new checkpoint store will lock the zk node so that the old checkpoint
        // store can not subsume the oldest checkpoint. Here we should shut down
        // this checkpoint store to avoid this problem.
        newScheduler.shutDownCheckpointStore(newScheduler.requestJobStatus());
    }

    private static void clearSsgNetworkMemory(JobGraph jobGraph) {
        // Because the slotSharingGroup network memory will be calculated when the executionGraph is
        // initialized, but the calculation only takes effect when the network is MemorySize.ZERO.
        // Therefore, after the creation of a new jobGraph, it is necessary to clear the
        // slotSharingGroup network memory to prevent fine-grained job scheduling failed.
        jobGraph.getVertices()
                .forEach(
                        jobVertex -> {
                            SlotSharingGroup slotSharingGroup = jobVertex.getSlotSharingGroup();
                            if (!slotSharingGroup
                                    .getResourceProfile()
                                    .equals(ResourceProfile.UNKNOWN)) {
                                ResourceProfile profile =
                                        ResourceProfile.newBuilder(
                                                        slotSharingGroup.getResourceProfile())
                                                .setNetworkMemory(MemorySize.ZERO)
                                                .build();
                                slotSharingGroup.setResourceProfile(profile);
                            }
                        });
    }

    CompletableFuture<Integer> updateJob(
            JobGraphWriter jobGraphStore,
            JobUpdateActions actions,
            boolean isSessionMode,
            int requestId) {
        log.info("Received a job update actions {}.", actions);
        JobGraph newJobGraph;
        try {
            newJobGraph = generateNewJobGraphBeforeUpdate(actions);
        } catch (JobUpdateRequestRejectionException e) {
            return FutureUtils.completedExceptionally(new CompletionException(e));
        }

        log.info("Start update...");
        inJobUpdate = true;
        long startTimestamp = System.currentTimeMillis();
        JobUpdateActionsAndStatus jobUpdateActionsAndStatus =
                new JobUpdateActionsAndStatus(actions, requestId);
        jobUpdateActionStore.add(requestId, jobUpdateActionsAndStatus);
        try {
            jobUpdateMetricsManager.start(
                    requestId,
                    actions.containsJobRescaleAction(),
                    actions.containsJobConfigUpdateAction(),
                    actions.containsJobReplaceAction());
        } catch (Exception e) {
            log.warn(
                    "Illegal job update request: Requires at least one update request of a known type, such as {}, {}, {}.",
                    JobUpdateRequestType.RESCALE_JOB.name(),
                    JobUpdateRequestType.UPDATE_CONFIG.name(),
                    JobUpdateRequestType.REPLACE_JOB.name());
        }
        updateJobWithNewJobGraph(actions, jobGraphStore, isSessionMode, newJobGraph)
                .whenComplete(
                        (Acknowledge ignored, Throwable throwable) -> {
                            if (throwable == null) {
                                if (actions.isJobRestartRequired()) {
                                    context.updateJobGraphAndScheduler(
                                            jobGraph,
                                            scheduler,
                                            newJobManagerJobMetricGroup,
                                            newExecutionDeploymentTracker,
                                            this.newJobStatusListener);
                                    newJobManagerJobMetricGroup.registerMetrics();
                                    jobMetricGroupFactory.putJobMetricGroup(
                                            jobGraph.getJobID(), newJobManagerJobMetricGroup);
                                    jobUpdateActionsAndStatus.setStatus(JobUpdateStatus.COMPLETED);
                                    jobUpdateActionsAndStatus.setJobUpdateDuration(
                                            System.currentTimeMillis() - startTimestamp);

                                    jobUpdateMetricsManager.finish(
                                            true,
                                            getLatestRestoredCheckpointStats(scheduler)
                                                    .orElse(null));

                                    log.info(
                                            "Job update {} finished successfully. Resuming job with the new scheduler...",
                                            requestId);
                                    scheduler.startScheduling();
                                } else {
                                    context.updateJobGraph(jobGraph);
                                    jobUpdateActionsAndStatus.setStatus(JobUpdateStatus.COMPLETED);
                                    jobUpdateActionsAndStatus.setJobUpdateDuration(
                                            System.currentTimeMillis() - startTimestamp);
                                    jobUpdateMetricsManager.finish(false, null);
                                    log.info(
                                            "Job update {} finished successfully without restart job.",
                                            requestId);
                                }
                                inJobUpdate = false;
                            }
                        })
                .exceptionally(
                        throwable -> {
                            Throwable error = ExceptionUtils.stripCompletionException(throwable);
                            jobUpdateActionsAndStatus.setStatus(JobUpdateStatus.FAILED);
                            jobUpdateMetricsManager.fail();
                            inJobUpdate = false;
                            jobUpdateActionsAndStatus.setJobUpdateDuration(
                                    System.currentTimeMillis() - startTimestamp);
                            if (error instanceof JobModificationException) {
                                jobUpdateActionsAndStatus.setFailure(error, FailureSeverity.LOW);
                                scheduler.startCheckpointScheduler();
                                final String msg = "Job update failed due to job modified error.";
                                log.error(msg, error);
                            } else {
                                jobUpdateActionsAndStatus.setFailure(
                                        error, FailureSeverity.CRITICAL);
                                final String msg =
                                        "Job update failed due to unexpected error. Notify fatal error.";
                                log.error(msg, error);
                                // An unhandled error means the job state can be corrupted
                                // Notify JM as a fatalError to trigger JM failOver
                                RuntimeException unexpectedError = new RuntimeException(msg, error);
                                context.handleJobMasterError(unexpectedError);
                            }
                            return null;
                        });
        return CompletableFuture.completedFuture(requestId);
    }

    private Optional<RestoredCheckpointStats> getLatestRestoredCheckpointStats(
            DefaultScheduler scheduler) {
        return Optional.ofNullable(scheduler.getExecutionGraph().getCheckpointStatsSnapshot())
                .map(CheckpointStatsSnapshot::getLatestRestoredCheckpoint);
    }

    private JobGraph generateNewJobGraphBeforeUpdate(JobUpdateActions actions)
            throws JobUpdateRequestRejectionException {
        if (inJobUpdate) {
            final String msg =
                    String.format(
                            "Job update %s is rejected because a previous update is still in progress.",
                            actions);
            log.warn(msg);
            throw new JobUpdateRequestRejectionException(
                    msg, JobUpdateRequestRejectionType.CONCURRENT_UPDATES);
        }

        if (jobGraph.getJobType() == JobType.BATCH) {
            final String msg =
                    String.format(
                            "Job update %s is rejected because the job %s is a batch job.",
                            actions, jobGraph.getJobID());
            log.warn(msg);
            throw new JobUpdateRequestRejectionException(
                    msg, JobUpdateRequestRejectionType.INVALID_JOB_TYPE);
        }

        JobStatus jobStatus = scheduler.requestJobStatus();
        if (jobStatus != JobStatus.RUNNING && jobStatus != JobStatus.RESTARTING) {
            final String msg =
                    String.format(
                            "Job update %s is rejected because the job %s is not running.",
                            actions, jobGraph.getJobID());
            log.warn(msg);
            throw new JobUpdateRequestRejectionException(
                    msg, JobUpdateRequestRejectionType.INVALID_JOB_STATUS);
        }

        if (!scheduler.getExecutionGraph().isUpgradeFinished()) {
            final String msg =
                    String.format(
                            "Job update %s is rejected because the job %s is still in grey upgrading.",
                            actions, jobGraph.getJobID());
            log.warn(msg);
            throw new JobUpdateRequestRejectionException(
                    msg, JobUpdateRequestRejectionType.JOB_GREY_UPGRADING);
        }

        // generate a new JobGraph with the job update request
        JobGraph newJobGraph = actions.getReplacementJobGraph();
        if (newJobGraph == null) {
            try {
                // Make a deep copy of current JobGraph to avoid racing
                newJobGraph = InstantiationUtil.clone(jobGraph, context.getUserClassLoader());
                clearSsgNetworkMemory(newJobGraph);
            } catch (Exception e) {
                String msg =
                        String.format(
                                "Failed to make a copy of current job graph %s",
                                jobGraph.getJobID());
                log.warn(msg, e);
                throw new JobUpdateRequestRejectionException(
                        msg, e, JobUpdateRequestRejectionType.UNEXPECTED);
            }
        } else {
            if (!newJobGraph.getJobID().equals(jobGraph.getJobID())) {
                String msg =
                        String.format(
                                "The job replacement update is rejected because there is a "
                                        + "difference between the new job id %s and original job id %s.",
                                newJobGraph.getJobID(), jobGraph.getJobID());
                log.warn(msg);
                throw new JobUpdateRequestRejectionException(
                        msg, JobUpdateRequestRejectionType.INVALID_REQUEST);
            }
            if (!CollectionUtils.isEqualCollection(
                    jobGraph.getUserJars(), newJobGraph.getUserJars())) {
                String msg =
                        String.format(
                                "The job replacement update is rejected because there is a "
                                        + "difference between the new userJars %s and original userJars %s.",
                                newJobGraph.getUserJars(), jobGraph.getUserJars());
                log.warn(msg);
                throw new JobUpdateRequestRejectionException(
                        msg, JobUpdateRequestRejectionType.INVALID_REQUEST);
            } else {
                newJobGraph.setClasspaths(jobGraph.getClasspaths());
            }
        }

        boolean updated;
        try {
            updated =
                    actions.updateJob(
                            newJobGraph,
                            context.getUserClassLoader(),
                            this::getParallelismAccordingToKafka);
        } catch (Throwable t) {
            String msg =
                    String.format(
                            "Failed to update the job graph for job %s.", jobGraph.getJobID());
            log.warn(msg, t);
            throw new JobUpdateRequestRejectionException(
                    msg, t, JobUpdateRequestRejectionType.INVALID_REQUEST);
        }
        if (!updated) {
            String msg =
                    "Invalid job update request: the request does not change the job in any aspect.";
            log.warn(msg);
            throw new JobUpdateRequestRejectionException(
                    msg, JobUpdateRequestRejectionType.NOTHING_CHANGED);
        }

        try {
            rewriteDistributionPattern(newJobGraph);
        } catch (IOException e) {
            String msg =
                    String.format(
                            "Failed to rewrite the distribution pattern for job %s.",
                            jobGraph.getJobID());
            log.warn(msg, e);
            throw new JobUpdateRequestRejectionException(
                    msg, e, JobUpdateRequestRejectionType.UNEXPECTED);
        }

        // sanity check
        if (!checkForwardEdgeParallelism(newJobGraph)) {
            String msg =
                    "Invalid job update request: the parallelism of forward edge upstream and downstream tasks are not the same.";
            throw new JobUpdateRequestRejectionException(
                    msg, JobUpdateRequestRejectionType.INVALID_REQUEST);
        }

        return newJobGraph;
    }

    private int getParallelismAccordingToKafka(
            JobVertexID sourceJobVertexId, int newParallelism, Configuration configuration) {
        ExecutionJobVertex jobVertex =
                scheduler.getExecutionGraph().getJobVertex(sourceJobVertexId);
        checkNotNull(jobVertex);
        checkArgument(jobVertex.getInputs().isEmpty());

        Optional<Integer> optional =
                jobVertex.getSourceCoordinators().stream()
                        .map(
                                sourceCoordinator ->
                                        KafkaSourceUtils
                                                .computeSourceParallelismAccordingToKafkaTopicPartitions(
                                                        sourceCoordinator.getSource(),
                                                        newParallelism,
                                                        configuration))
                        .findFirst();

        return optional.orElse(-1);
    }

    private CompletableFuture<Acknowledge> updateJobWithNewJobGraph(
            JobUpdateActions actions,
            JobGraphWriter jobGraphStore,
            boolean isSessionMode,
            JobGraph newJobGraph) {
        if (actions.isJobRestartRequired()) {
            // update the job with the new JobGraph.
            log.info("Update job {} with new job graph.", jobGraph.getJobID());
            try {
                final boolean localRecovery =
                        !actions.containsJobReplaceAction()
                                && jobMasterConfiguration.getBoolean(LOCAL_RECOVERY)
                                && isCoarseGrainedJob(scheduler.getExecutionGraph());

                return updateJobWithRestart(
                        localRecovery,
                        newJobGraph,
                        actions.getConfiguration(),
                        jobGraphStore,
                        isSessionMode);
            } catch (Throwable t) {
                String msg =
                        String.format(
                                "Failed to update job %s with new job graph.", jobGraph.getJobID());
                log.warn(msg, t);
                return FutureUtils.completedExceptionally(new JobModificationException(msg, t));
            }
        } else {
            log.info("Update job {} without restart.", jobGraph.getJobID());
            try {
                return updateJobWithoutRestart(newJobGraph, jobGraphStore);
            } catch (Throwable t) {
                String msg =
                        String.format(
                                "Failed to update job %s without restart with new configuration.",
                                jobGraph.getJobID());
                log.warn(msg, t);
                return FutureUtils.completedExceptionally(new JobModificationException(msg, t));
            }
        }
    }

    private void rewriteDistributionPattern(JobGraph newJobGraph) throws IOException {
        JobEdgePartitionerUpdater partitionerUpdater =
                checkNotNull(newJobGraph.getEdgePartitionerUpdater());
        for (JobVertex vertex : newJobGraph.getVertices()) {
            partitionerUpdater.updateOutputPartitioner(
                    vertex, jobGraph.getJobConfiguration(), context.getUserClassLoader());
        }
    }

    private boolean checkForwardEdgeParallelism(JobGraph newJobGraph) {
        boolean isValidGraph = true;
        for (JobVertex jobVertex : newJobGraph.getVertices()) {
            for (JobEdge jobEdge : jobVertex.getInputs()) {
                if (jobEdge.isForward()
                        && jobEdge.getSource().getProducer().getParallelism()
                                != jobVertex.getParallelism()) {
                    isValidGraph = false;
                    log.warn(
                            "The parallelism of forward edge upstream and downstream tasks are not "
                                    + "the same. Parallelism is {} for upstream task {}, while "
                                    + "parallelism is {} for downstream task {}.",
                            jobEdge.getSource().getProducer().getParallelism(),
                            jobEdge.getSource().getProducer(),
                            jobVertex.getParallelism(),
                            jobVertex);
                }
            }
        }
        return isValidGraph;
    }

    private boolean isCoarseGrainedJob(ExecutionGraph executionGraph) {
        for (ExecutionJobVertex vertex : executionGraph.getVerticesTopologically()) {
            if (!vertex.getSlotSharingGroup()
                    .getResourceProfile()
                    .equals(ResourceProfile.UNKNOWN)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Update the job with the given {@link JobGraph}.
     *
     * @param newJobGraph is the new {@link JobGraph} to update current job
     * @return Future which is completed with {@link Acknowledge} once the update was successful
     */
    private CompletableFuture<Acknowledge> updateJobWithRestart(
            boolean localRecovery,
            JobGraph newJobGraph,
            Configuration requestConfig,
            JobGraphWriter jobGraphStore,
            boolean isSessionMode) {

        // 1. disable checkpoint coordinator scheduler to suppress checkpoints scheduling and
        // abort pending ones
        stopCheckpointScheduler();

        // 2 generate new ExecutionGraph with the new JobGraph and restore states
        CompletableFuture<DefaultScheduler> schedulerFuture =
                createNewScheduler(newJobGraph, requestConfig);

        // 3. pre-allocate resources
        ResourceCounter oldResourceCounter = scheduler.getRequiredResources();
        CompletableFuture<Collection<SlotRequestId>> preAllocateResourcesFuture =
                preAllocateResources(schedulerFuture, oldResourceCounter, requestConfig);

        // 4. trigger a checkpoint
        CompletableFuture<Boolean> triggerCheckpointFuture =
                triggerCheckpoint(preAllocateResourcesFuture, schedulerFuture, requestConfig);

        // 5.1 restore scheduler
        CompletableFuture<Void> restoreFuture =
                restoreScheduler(triggerCheckpointFuture, schedulerFuture);

        // 5.2 assign preferred location if enable local recovery
        CompletableFuture<Set<ResourceID>> assignPreferredLocationsToGraphFuture;
        if (localRecovery) {
            assignPreferredLocationsToGraphFuture =
                    assignPreferredLocationsToGraph(
                            schedulerFuture, restoreFuture, oldResourceCounter);
        } else {
            assignPreferredLocationsToGraphFuture =
                    restoreFuture.thenApply(ignored -> new HashSet<>());
        }

        // 6.1 handle exceptions and wrap them into JobModificationException and
        // skip the stage that will affect the original job
        CompletableFuture<Void> handleLowSeverityExceptionsFuture =
                handleLowSeverityExceptions(assignPreferredLocationsToGraphFuture);

        // 6.2 close the current job
        final CompletableFuture<Void> terminationFuture =
                closeCurrentJob(handleLowSeverityExceptionsFuture);

        // 7. release taskManagers
        CompletableFuture<Acknowledge> releaseFuture =
                releaseTaskManagers(
                        isSessionMode,
                        assignPreferredLocationsToGraphFuture,
                        schedulerFuture,
                        oldResourceCounter,
                        terminationFuture);

        // 8. free pre-allocated slots and cancel other slots before new scheduler start.
        CompletableFuture<Acknowledge> freePreAllocatedSlotsFuture =
                freePreAllocatedSlots(preAllocateResourcesFuture, releaseFuture, schedulerFuture);

        // 9. persist the new JobGraph if the update is succeeded
        return persistNewJobGraph(
                newJobGraph, jobGraphStore, schedulerFuture, freePreAllocatedSlotsFuture);
    }

    private void stopCheckpointScheduler() {
        log.info("Stopping checkpoint coordinator...");
        scheduler.stopCheckpointScheduler();
    }

    private CompletableFuture<DefaultScheduler> createNewScheduler(
            JobGraph newJobGraph, Configuration requestConfig) {
        boolean lazyRestoreTaskState =
                requestConfig.getBoolean(
                        JobUpdateOptions.HOT_UPDATE_LAZY_RESTORE_STATE_ENABLED,
                        jobMasterConfiguration.getBoolean(
                                JobUpdateOptions.HOT_UPDATE_LAZY_RESTORE_STATE_ENABLED));
        boolean useRescalableTaskLocalStateStore =
                requestConfig.getBoolean(
                        JobUpdateOptions.HOT_UPDATE_RESCALABLE_TASK_LOCAL_STATE_STORE_ENABLED,
                        jobMasterConfiguration.getBoolean(
                                JobUpdateOptions
                                        .HOT_UPDATE_RESCALABLE_TASK_LOCAL_STATE_STORE_ENABLED));

        return CompletableFuture.supplyAsync(
                () -> {
                    try {
                        jobUpdateMetricsManager.startNewStage(
                                JobUpdateStage.CREATING_NEW_SCHEDULER);
                        log.info("Creating a new Scheduler with the new JobGraph...");

                        // generate new Scheduler
                        DefaultScheduler newScheduler = createNewSchedulerInternal(newJobGraph);
                        // TODO: Enable lazy restore and rescalable task local state store
                        //                        newScheduler
                        //                                .getExecutionGraph()
                        //
                        // .setIsLazyRestoreTaskState(lazyRestoreTaskState);
                        //                        newScheduler
                        //                                .getExecutionGraph()
                        //                                .setIsUseRescalableTaskLocalStateStore(
                        //                                        useRescalableTaskLocalStateStore);
                        newScheduler.registerTaskStateListener(
                                () -> notifyAllTaskRunning(newScheduler));
                        return newScheduler;
                    } catch (Throwable t) {
                        final String msg = "Failed to create the new Scheduler .";
                        Exception error = new FlinkException(msg, t);
                        throw new CompletionException(error);
                    }
                },
                context.getMainThreadExecutor());
    }

    private void notifyAllTaskRunning(DefaultScheduler newScheduler) {
        jobUpdateMetricsManager.notifyAllTasksRunning();
        // TODO: Enable lazy restore and rescalable task local state store
        //        newScheduler.getExecutionGraph().setIsLazyRestoreTaskState(false);
        //        newScheduler.getExecutionGraph().setIsUseRescalableTaskLocalStateStore(false);
    }

    private CompletableFuture<Collection<SlotRequestId>> preAllocateResources(
            CompletableFuture<DefaultScheduler> schedulerFuture,
            ResourceCounter oldResourceCounter,
            Configuration requestConfig) {
        boolean enablePreAllocateResources =
                requestConfig.getBoolean(
                        JobUpdateOptions.HOT_UPDATE_PRE_ALLOCATE_RESOURCES_ENABLED,
                        jobMasterConfiguration.getBoolean(
                                JobUpdateOptions.HOT_UPDATE_PRE_ALLOCATE_RESOURCES_ENABLED));
        long preAllocateResourcesTimeout =
                requestConfig.getLong(
                        JobUpdateOptions.HOT_UPDATE_PRE_ALLOCATE_RESOURCES_TIMEOUT,
                        jobMasterConfiguration.getLong(
                                JobUpdateOptions.HOT_UPDATE_PRE_ALLOCATE_RESOURCES_TIMEOUT,
                                jobMasterConfiguration.get(
                                        JobManagerOptions.SLOT_REQUEST_TIMEOUT)));
        if (enablePreAllocateResources) {
            return schedulerFuture.thenCompose(
                    scheduler -> {
                        jobUpdateMetricsManager.startNewStage(
                                JobUpdateStage.PRE_ALLOCATING_RESOURCE);
                        ResourceCounter newResourceCounter = scheduler.getRequiredResources();
                        ResourceCounter requiredResourceCounter =
                                newResourceCounter.subtract(oldResourceCounter);

                        if (!requiredResourceCounter.isEmpty()) {
                            log.info(
                                    "Pre-allocate resources before updating the job. Extra required resources: {}",
                                    requiredResourceCounter);
                            // Hook A: notify RM of new expected worker count before pre-allocating
                            int numSlotsPerTM =
                                    jobMasterConfiguration.get(TaskManagerOptions.NUM_TASK_SLOTS);
                            int expectedTMs =
                                    ResourceManagerUtils.calculateExpectedTMCount(
                                            newResourceCounter.getTotalResourceCount(),
                                            numSlotsPerTM);
                            context.notifyExpectedWorkerCount(expectedTMs);
                            return scheduler.preAllocateSlots(
                                    requiredResourceCounter,
                                    Time.milliseconds(preAllocateResourcesTimeout));
                        } else {
                            return CompletableFuture.completedFuture(new ArrayList<>());
                        }
                    });
        } else {
            return schedulerFuture.thenCompose(
                    ignored -> CompletableFuture.completedFuture(new ArrayList<>()));
        }
    }

    /**
     * This method will return a future with a flag that identify whether triggered checkpoint
     * before suspending old scheduler.
     */
    private CompletableFuture<Boolean> triggerCheckpoint(
            CompletableFuture<Collection<SlotRequestId>> preAllocateResourcesFuture,
            CompletableFuture<DefaultScheduler> schedulerFuture,
            Configuration requestConfig) {
        JobUpdateOptions.CheckpointTriggerType checkpointTriggerType =
                requestConfig
                        .getOptional(JobUpdateOptions.HOT_UPDATE_TRIGGER_CHECKPOINT)
                        .orElse(
                                jobMasterConfiguration.get(
                                        JobUpdateOptions.HOT_UPDATE_TRIGGER_CHECKPOINT));

        return preAllocateResourcesFuture
                .thenCombine(schedulerFuture, (ignored, newScheduler) -> newScheduler)
                .thenCompose(
                        newScheduler -> {
                            jobUpdateMetricsManager.startNewStage(JobUpdateStage.TAKING_SNAPSHOT);
                            if (checkpointTriggerType == JobUpdateOptions.CheckpointTriggerType.NONE
                                    || !isPeriodicCheckpointEnabled(scheduler)) {
                                return CompletableFuture.completedFuture(false);
                            } else if (checkpointTriggerType
                                    == JobUpdateOptions.CheckpointTriggerType.FORCED) {
                                try {
                                    log.info("Triggering a checkpoint before job update...");
                                    shutDownCheckpointStore(newScheduler);
                                    return scheduler
                                            .triggerCheckpoint(CheckpointType.DEFAULT)
                                            .thenApply(
                                                    completedCheckpoint -> {
                                                        try {
                                                            newScheduler
                                                                    .synchronizeCheckpointStore();
                                                            return true;
                                                        } catch (Exception e) {
                                                            throw new CompletionException(
                                                                    new FlinkException(e));
                                                        }
                                                    });
                                } catch (Throwable t) {
                                    final String msg =
                                            "Failed to trigger checkpoint before close job.";
                                    Exception error = new FlinkException(msg, t);
                                    throw new CompletionException(error);
                                }
                            } else {
                                return triggerBestEffortCheckpoint(newScheduler);
                            }
                        });
    }

    private CompletableFuture<Boolean> triggerBestEffortCheckpoint(DefaultScheduler newScheduler) {
        int consecutiveSuccessfulNumber =
                jobMasterConfiguration.getInteger(
                        JobUpdateOptions
                                .HOT_UPDATE_BEST_EFFORT_CHECKPOINT_LATEST_CONSECUTIVE_SUCCESSFUL_NUMBER);
        Duration bestEffortCheckpointMinPause =
                jobMasterConfiguration.get(
                        JobUpdateOptions.HOT_UPDATE_BEST_EFFORT_CHECKPOINT_MIN_INTERVAL);
        Duration bestEffortCheckpointTimeout =
                jobMasterConfiguration.get(
                        JobUpdateOptions.HOT_UPDATE_BEST_EFFORT_CHECKPOINT_TIMEOUT);

        ExecutionGraph executionGraph = scheduler.getExecutionGraph();
        CheckpointStatsSnapshot checkpointStatsSnapshot =
                executionGraph.getCheckpointStatsSnapshot();

        if (checkpointStatsSnapshot == null) {
            final String msg = "Checkpointing has not been enabled.";
            Exception error = new JobModificationException(msg);
            log.warn("Failed to update job", error);
            throw new CompletionException(error);
        }

        if (!enableTriggerBestEffortCheckpoint(
                checkpointStatsSnapshot.getHistory(),
                consecutiveSuccessfulNumber,
                bestEffortCheckpointTimeout,
                bestEffortCheckpointMinPause)) {
            return CompletableFuture.completedFuture(false);
        } else {
            log.info("Triggering a best-effort checkpoint before job update...");

            try {
                shutDownCheckpointStore(newScheduler);
            } catch (Exception e) {
                log.warn(
                        "Failed to shut down checkpoint store before trigger best-effort checkpoint.");
                // Here we do not need throw exception because the trigger action is best-effort.
                return CompletableFuture.completedFuture(false);
            }

            return scheduler
                    .triggerCheckpoint(
                            CheckpointType.DEFAULT, bestEffortCheckpointTimeout.toMillis())
                    .handle(
                            (ignored, throwable) -> {
                                try {
                                    newScheduler.synchronizeCheckpointStore();
                                } catch (Exception e) {
                                    throw new CompletionException(new FlinkException(e));
                                }
                                if (throwable != null) {
                                    log.warn(
                                            "Could not complete best-effort checkpoint, caused by: ",
                                            throwable);
                                    return false;
                                }
                                return true;
                            });
        }
    }

    private boolean enableTriggerBestEffortCheckpoint(
            CheckpointStatsHistory history,
            int consecutiveSuccessfulNumber,
            Duration bestEffortCheckpointTimeout,
            Duration bestEffortCheckpointMinPause) {
        List<AbstractCheckpointStats> checkpoints = history.getCheckpoints();
        checkState(
                consecutiveSuccessfulNumber > 0,
                "The consecutive successful checkpoint number must be positive.");
        checkNotNull(bestEffortCheckpointTimeout);
        checkNotNull(bestEffortCheckpointMinPause);
        if (checkpoints.size() < consecutiveSuccessfulNumber) {
            return false;
        }
        if (!checkpoints
                .subList(checkpoints.size() - consecutiveSuccessfulNumber, checkpoints.size())
                .stream()
                .allMatch(
                        checkpoint ->
                                checkpoint.getStatus() == CheckpointStatsStatus.COMPLETED
                                        && checkpoint.getEndToEndDuration()
                                                < bestEffortCheckpointTimeout.toMillis())) {
            return false;
        }
        return System.currentTimeMillis()
                        - checkpoints.get(checkpoints.size() - 1).getTriggerTimestamp()
                >= bestEffortCheckpointMinPause.toMillis();
    }

    private CompletableFuture<Void> restoreScheduler(
            CompletableFuture<Boolean> triggerCheckpointFuture,
            CompletableFuture<DefaultScheduler> schedulerFuture) {
        return triggerCheckpointFuture.thenAcceptBoth(
                schedulerFuture,
                (isTriggeredCheckpoint, newScheduler) -> {
                    if (isTriggeredCheckpoint) {
                        try {
                            newScheduler.explicitlyRestoreAfterHotUpdateCreateNewScheduler();
                        } catch (Throwable t) {
                            final String msg =
                                    "Failed to restore states from the latest checkpoint.";
                            Exception error = new FlinkException(msg, t);
                            throw new CompletionException(error);
                        }
                    }
                });
    }

    private boolean isPeriodicCheckpointEnabled(DefaultScheduler scheduler) {
        return scheduler.getExecutionGraph().getCheckpointCoordinator() != null
                && scheduler
                        .getExecutionGraph()
                        .getCheckpointCoordinator()
                        .isPeriodicCheckpointingConfigured();
    }

    private CompletableFuture<Void> handleLowSeverityExceptions(
            CompletableFuture<?> preStageFuture) {
        return preStageFuture
                .handle(
                        (ignored, throwable) -> {
                            if (throwable != null) {
                                Exception error =
                                        new JobModificationException(
                                                ExceptionUtils.stripCompletionException(throwable));
                                log.warn("Failed to update job", error);
                                throw new CompletionException(error);
                            }
                            return ignored;
                        })
                .thenAccept(ignored -> {});
    }

    private CompletableFuture<Void> closeCurrentJob(
            CompletableFuture<Void> handleExceptionsFuture) {
        return handleExceptionsFuture
                .thenCompose(
                        ignored -> {
                            jobUpdateMetricsManager.startNewStage(
                                    JobUpdateStage.SUSPENDING_OLD_SCHEDULER);
                            jobUpdateMetricsManager.markDowntimeStarted();
                            log.info("Closing the old scheduler to update the job...");
                            // Retain checkpoint after cancellation.
                            scheduler.retainLatestCheckpointAndGetExternalPointer();
                            // Because SchedulerNG#closeAsync() will suspend graph immediately
                            // and will not wait for task cancel to complete. So we need a different
                            // close which could wait all task canceled.
                            return scheduler.cancelAllTasksAndCloseAsync();
                        })
                .thenCompose(ignored -> scheduler.getJobTerminationFuture())
                .thenAccept(
                        (JobStatus jobStatus) -> {
                            if (jobStatus != JobStatus.SUSPENDED) {
                                final String msg =
                                        String.format(
                                                "Job %s update failed because we could not suspend the execution graph.",
                                                jobGraph.getName());
                                log.info(msg);
                                throw new CompletionException(new FlinkException(msg));
                            } else {
                                jobUpdateMetricsManager.logLastCanceledOrFailedExecution(
                                        ((DefaultExecutionGraph) scheduler.getExecutionGraph())
                                                .getLastExecutionOnCanceledOrFailed()
                                                .orElse(null));
                            }
                        });
    }

    private CompletableFuture<Acknowledge> releaseTaskManagers(
            boolean isSessionMode,
            CompletableFuture<Set<ResourceID>> assignPreferredLocationsToGraphFuture,
            CompletableFuture<DefaultScheduler> schedulerFuture,
            ResourceCounter oldResourceCounter,
            CompletableFuture<Void> terminationFuture) {
        CompletableFuture<Acknowledge> releaseFuture;
        if (!isSessionMode) {
            releaseFuture =
                    terminationFuture
                            .thenCombine(schedulerFuture, (unused, scheduler) -> scheduler)
                            .thenCombine(assignPreferredLocationsToGraphFuture, Tuple2::of)
                            .thenCompose(
                                    tuple2 -> {
                                        DefaultScheduler scheduler = tuple2.f0;
                                        Set<ResourceID> taskManagersToReserve = tuple2.f1;

                                        ResourceCounter resourceCounter =
                                                scheduler.getRequiredResources();
                                        ResourceCounter releaseResource =
                                                oldResourceCounter.subtract(resourceCounter);

                                        if (!releaseResource.isEmpty()) {
                                            String msg =
                                                    "Releasing TaskManagers which are no longer needed after the job update.";
                                            FlinkExpectedException flinkExpectedException =
                                                    new FlinkExpectedException(msg);
                                            return context.disconnectAndReleaseTaskManagers(
                                                    releaseResource,
                                                    taskManagersToReserve,
                                                    flinkExpectedException);
                                        } else {
                                            return CompletableFuture.completedFuture(
                                                    Acknowledge.get());
                                        }
                                    })
                            .thenApplyAsync(
                                    // Because the returned future by rpc call is not completed in
                                    // the main thread. Here we should reset it to the main thread.
                                    acknowledge -> acknowledge,
                                    context.getMainThreadExecutor());
        } else {
            releaseFuture =
                    terminationFuture.thenCompose(
                            (Void ignored) -> CompletableFuture.completedFuture(Acknowledge.get()));
        }
        return releaseFuture;
    }

    private CompletableFuture<Acknowledge> persistNewJobGraph(
            JobGraph newJobGraph,
            JobGraphWriter jobGraphStore,
            CompletableFuture<DefaultScheduler> schedulerFuture,
            CompletableFuture<Acknowledge> freePreAllocatedSlotsFuture) {
        return freePreAllocatedSlotsFuture.thenCombine(
                schedulerFuture,
                (unused, newScheduler) -> {
                    this.scheduler = newScheduler;
                    try {
                        persistNewJobGraph(newJobGraph, jobGraphStore);
                        return Acknowledge.get();
                    } catch (Throwable t) {
                        final String msg =
                                String.format(
                                        "Failed to persist the new job graph of job %s",
                                        newJobGraph.getJobID());
                        log.warn(msg, t);
                        throw new CompletionException(new FlinkException(msg, t));
                    }
                });
    }

    private CompletableFuture<Acknowledge> freePreAllocatedSlots(
            CompletableFuture<Collection<SlotRequestId>> preAllocateResourcesFuture,
            CompletableFuture<Acknowledge> releaseFuture,
            CompletableFuture<DefaultScheduler> schedulerFuture) {
        return FutureUtils.composeAfterwards(
                        releaseFuture,
                        () ->
                                schedulerFuture.thenCombine(
                                        preAllocateResourcesFuture,
                                        (scheduler, slotRequestIds) -> {
                                            scheduler.releasePreAllocatedSlots(slotRequestIds);
                                            return Acknowledge.get();
                                        }))
                .thenApply(ignored -> Acknowledge.get());
    }

    /**
     * Update the job config with the given {@link JobGraph} without restart.
     *
     * @param newJobGraph is the new {@link JobGraph} to update current job
     * @return Future which is completed with {@link Acknowledge} once the update was successful
     */
    private CompletableFuture<Acknowledge> updateJobWithoutRestart(
            JobGraph newJobGraph, JobGraphWriter jobGraphStore) {
        if (!Objects.equals(
                newJobGraph.getCheckpointingSettings().getCheckpointCoordinatorConfiguration(),
                jobGraph.getCheckpointingSettings().getCheckpointCoordinatorConfiguration())) {
            try {
                updateCheckpointConfig(newJobGraph);
            } catch (Exception e) {
                final String msg =
                        String.format(
                                "Failed to update the checkpoint configuration of job %s",
                                newJobGraph.getJobID());
                log.warn(msg, e);
                throw new CompletionException(new FlinkException(msg, e));
            }
        }

        // If persist jobGraph fails, we should return an exceptionally completed completableFuture
        // to trigger JM fatal error instead of throw completionException to avoid the exception
        // being caught by the outer layer and wrapped into JobModificationException.
        try {
            persistNewJobGraph(newJobGraph, jobGraphStore);
            return CompletableFuture.completedFuture(Acknowledge.get());
        } catch (Throwable t) {
            final String msg =
                    String.format(
                            "Failed to persist the new job graph of job %s",
                            newJobGraph.getJobID());
            log.warn(msg, t);
            return FutureUtils.completedExceptionally(t);
        }
    }

    private void persistNewJobGraph(JobGraph newJobGraph, JobGraphWriter jobGraphStore)
            throws Exception {
        log.info("Persisting the new JobGraph...");
        jobGraphStore.putJobGraph(newJobGraph);
        this.jobGraph = newJobGraph;
    }

    private void updateCheckpointConfig(JobGraph newJobGraph) {
        ExecutionGraph executionGraph = scheduler.getExecutionGraph();
        CheckpointCoordinatorConfiguration config =
                newJobGraph.getCheckpointingSettings().getCheckpointCoordinatorConfiguration();

        // 1. update the checkpoint coordinator configuration in executionGraph.
        executionGraph.updateCheckpointCoordinatorConfiguration(config);

        // 2. update checkpoint coordinator field and reschedule checkpoint.
        CheckpointCoordinator checkpointCoordinator = executionGraph.getCheckpointCoordinator();
        if (checkpointCoordinator == null) {
            log.info(
                    "Could not update checkpoint config because the checkpoint coordinator is null");
        } else {
            checkpointCoordinator.updateCheckpointConfigAndReschedule(
                    config, executionGraph::registerJobStatusListener);
        }
    }

    private DefaultScheduler createNewSchedulerInternal(JobGraph newJobGraph) throws Exception {
        // In order to prevent metric registration conflicts of the same scope when creating
        // scheduler, we use LazilyRegisteringJobManagerJobMetricGroup instead of
        // JobManagerJobMetricGroup here, and we can control the timing of registering metric by
        // calling LazilyRegisteringJobManagerJobMetricGroup#registerMetrics().
        newJobManagerJobMetricGroup =
                jobMetricGroupFactory.createLazilyRegisteringJobManagerJobMetricGroup(newJobGraph);
        newExecutionDeploymentTracker = new DefaultExecutionDeploymentTracker();
        newJobStatusListener = context.createNewJobStatusListener();
        jobUpdateMetricsManager.registerMetrics(newJobManagerJobMetricGroup);
        DefaultScheduler defaultScheduler =
                (DefaultScheduler)
                        context.createScheduler(
                                newJobGraph,
                                newExecutionDeploymentTracker,
                                newJobManagerJobMetricGroup,
                                newJobStatusListener);
        defaultScheduler.initializeJobRecoveryHandler();
        return defaultScheduler;
    }

    private CompletableFuture<Set<ResourceID>> assignPreferredLocationsToGraph(
            CompletableFuture<DefaultScheduler> schedulerFuture,
            CompletableFuture<Void> restoreFuture,
            ResourceCounter oldResourceCounter) {
        return schedulerFuture
                .thenCombine(restoreFuture, (newScheduler, ignored) -> newScheduler)
                .thenApply(
                        newScheduler -> {
                            if (!isRestoredFromPreviousCheckpoint(newScheduler, scheduler)) {
                                log.info(
                                        "Skip assigning preferred locations to the execution graph "
                                                + "because the current scheduler is not restored "
                                                + "from the previous checkpoint.");
                                return new HashSet<>();
                            }

                            log.info("Start assign preferred locations to graph.");
                            ResourceCounter newResourceCounter =
                                    newScheduler.getRequiredResources();
                            ResourceCounter releaseResource =
                                    oldResourceCounter.subtract(newResourceCounter);
                            Set<ResourceID> set =
                                    updatePreferredLocationsToGraph(releaseResource, newScheduler);
                            log.info("Finish assign preferred locations to graph");
                            return set;
                        });
    }

    /**
     * Checks if the current scheduler is restored from the previous scheduler's checkpoint.
     *
     * @param newScheduler the current scheduler
     * @param oldScheduler the previous scheduler
     * @return true if the current scheduler is restored from the last completed checkpoint of the
     *     previous scheduler; false otherwise
     */
    boolean isRestoredFromPreviousCheckpoint(
            DefaultScheduler newScheduler, DefaultScheduler oldScheduler) {
        CheckpointStatsSnapshot currentSnapshot =
                newScheduler.getExecutionGraph().getCheckpointStatsSnapshot();
        CheckpointStatsSnapshot previousSnapshot =
                oldScheduler.getExecutionGraph().getCheckpointStatsSnapshot();

        if (currentSnapshot == null || currentSnapshot.getLatestRestoredCheckpoint() == null) {
            return false;
        }

        if (previousSnapshot == null
                || previousSnapshot.getHistory().getLatestCompletedCheckpoint() == null) {
            return false;
        }

        return currentSnapshot.getLatestRestoredCheckpoint().getCheckpointId()
                == previousSnapshot.getHistory().getLatestCompletedCheckpoint().getCheckpointId();
    }

    private Set<ResourceID> updatePreferredLocationsToGraph(
            ResourceCounter resourceToRelease, DefaultScheduler newScheduler) {
        Map<ExecutionVertexID, Map<TaskManagerLocation, Long>> preferredLocationWeights =
                tryAssignPreferredLocationOrGetPreferredLocationWeights(
                        newScheduler.getExecutionGraph());

        TaskManagerReservationInfo candidateAvailableTaskManagerAfterScaleDown =
                context.getCandidateAvailableTaskManagerAfterReleaseResources(resourceToRelease);

        return newScheduler.updatePreferredLocations(
                preferredLocationWeights, candidateAvailableTaskManagerAfterScaleDown);
    }

    private Map<ExecutionVertexID, Map<TaskManagerLocation, Long>>
            tryAssignPreferredLocationOrGetPreferredLocationWeights(
                    ExecutionGraph newExecutionGraph) {
        Map<ExecutionVertexID, Map<TaskManagerLocation, Long>> preferredLocationWeights =
                new HashMap<>();
        for (ExecutionJobVertex ejv : newExecutionGraph.getVerticesTopologically()) {
            ExecutionJobVertex oldJobVertex = scheduler.getExecutionJobVertex(ejv.getJobVertexId());
            checkNotNull(oldJobVertex);
            checkState(oldJobVertex.getResourceProfile().equals(ResourceProfile.UNKNOWN));

            for (ExecutionVertex taskVertex : ejv.getTaskVertices()) {
                Map<Integer, Long> preferredPreSubtaskIndexAndStateSize =
                        taskVertex.getRestoredKeyedStateSizeWithPreSubtaskIndexes();
                preferredLocationWeights.put(
                        taskVertex.getID(),
                        preferredPreSubtaskIndexAndStateSize.entrySet().stream()
                                .filter(
                                        entry ->
                                                oldJobVertex
                                                        .getTaskVertices()[entry.getKey()]
                                                        .findLastLocation()
                                                        .isPresent())
                                .collect(
                                        Collectors.toMap(
                                                entry ->
                                                        oldJobVertex
                                                                .getTaskVertices()[entry.getKey()]
                                                                .findLastLocation()
                                                                .get(),
                                                Map.Entry::getValue,
                                                Long::sum)));
            }
        }
        return preferredLocationWeights;
    }

    CompletableFuture<JobUpdateActionsAndStatus> getJobUpdateActions(int requestId) {
        final JobUpdateActionsAndStatus jobUpdateActionsAndStatus =
                jobUpdateActionStore.get(requestId);
        if (jobUpdateActionsAndStatus == null) {
            String msg = String.format("Job update request %s is not found.", requestId);
            return FutureUtils.completedExceptionally(new IllegalArgumentException(msg));
        }
        return CompletableFuture.completedFuture(jobUpdateActionsAndStatus);
    }

    CompletableFuture<Collection<JobUpdateActionsAndStatus>> getAllJobUpdateActions() {
        return CompletableFuture.completedFuture(jobUpdateActionStore.getAllJobUpdateActions());
    }

    boolean isInJobUpdate() {
        return inJobUpdate;
    }
}
