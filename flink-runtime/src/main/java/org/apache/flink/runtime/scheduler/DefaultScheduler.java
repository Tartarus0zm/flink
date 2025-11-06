/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.flink.runtime.scheduler;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.failure.FailureEnricher;
import org.apache.flink.core.failure.FailureEnricher.Context;
import org.apache.flink.runtime.blocklist.BlockedTaskManager;
import org.apache.flink.runtime.blocklist.BlocklistContext;
import org.apache.flink.runtime.blocklist.BlocklistOperations;
import org.apache.flink.runtime.checkpoint.CheckpointCoordinator;
import org.apache.flink.runtime.checkpoint.CheckpointRecoveryFactory;
import org.apache.flink.runtime.checkpoint.CheckpointsCleaner;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.executiongraph.IOMetrics;
import org.apache.flink.runtime.executiongraph.JobStatusListener;
import org.apache.flink.runtime.executiongraph.failover.ExecutionFailureHandler;
import org.apache.flink.runtime.executiongraph.failover.FailoverStrategy;
import org.apache.flink.runtime.executiongraph.failover.FailureHandlingResult;
import org.apache.flink.runtime.executiongraph.failover.RestartBackoffTimeStrategy;
import org.apache.flink.runtime.executiongraph.failover.RestartPipelinedRegionFailoverStrategy;
import org.apache.flink.runtime.failure.DefaultFailureEnricherContext;
import org.apache.flink.runtime.io.network.ConnectionID;
import org.apache.flink.runtime.io.network.netty.exception.TransportException;
import org.apache.flink.runtime.io.network.partition.PartitionException;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobgraph.IntermediateResultPartitionID;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationGroup;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.jobmaster.slotpool.RequestSlotMatchingStrategy;
import org.apache.flink.runtime.metrics.groups.JobManagerJobMetricGroup;
import org.apache.flink.runtime.scheduler.exceptionhistory.FailureHandlingResultSnapshot;
import org.apache.flink.runtime.scheduler.strategy.ConsumedPartitionGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingStrategy;
import org.apache.flink.runtime.scheduler.strategy.SchedulingStrategyFactory;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;
import org.apache.flink.runtime.shuffle.ShuffleMaster;
import org.apache.flink.runtime.taskexecutor.TaskExecutionInfo;
import org.apache.flink.runtime.taskmanager.TaskExecutionState;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.update.TaskManagerReservationInfo;
import org.apache.flink.runtime.util.ResourceCounter;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.IterableUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.concurrent.FutureUtils;
import org.apache.flink.util.concurrent.ScheduledExecutor;

import org.slf4j.Logger;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/** The future default scheduler. */
public class DefaultScheduler extends SchedulerBase implements SchedulerOperations {

    protected final Logger log;

    private final ClassLoader userCodeLoader;

    protected final ExecutionSlotAllocator executionSlotAllocator;

    private final ExecutionFailureHandler executionFailureHandler;

    private final ScheduledExecutor delayExecutor;

    protected final SchedulingStrategy schedulingStrategy;

    private final ExecutionOperations executionOperations;

    private final Set<ExecutionVertexID> verticesWaitingForRestart;

    protected final ShuffleMaster<?> shuffleMaster;

    private final Map<AllocationID, Long> reservedAllocationRefCounters;

    // once an execution vertex is assigned an allocation/slot, it will reserve the allocation
    // until it is assigned a new allocation, or it finishes and does not need the allocation
    // anymore. The reserved allocation information is needed for local recovery.
    private final Map<ExecutionVertexID, AllocationID> reservedAllocationByExecutionVertex;

    protected final ExecutionDeployer executionDeployer;

    protected final FailoverStrategy failoverStrategy;

    protected final JobRecoveryHandler jobRecoveryHandler;

    protected final FailoverStrategy restartStrategyOnResultConsumable;

    protected final FailoverStrategy restartStrategyNotOnResultConsumable;

    private final Duration delayCheckExecutionStateTimeout;

    final RequestSlotMatchingStrategy requestSlotMatchingStrategy;

    protected DefaultScheduler(
            final Logger log,
            final JobGraph jobGraph,
            final Executor ioExecutor,
            final Configuration jobMasterConfiguration,
            final Consumer<ComponentMainThreadExecutor> startUpAction,
            final ScheduledExecutor delayExecutor,
            final ClassLoader userCodeLoader,
            final CheckpointsCleaner checkpointsCleaner,
            final CheckpointRecoveryFactory checkpointRecoveryFactory,
            final JobManagerJobMetricGroup jobManagerJobMetricGroup,
            final SchedulingStrategyFactory schedulingStrategyFactory,
            final FailoverStrategy.Factory failoverStrategyFactory,
            final RestartBackoffTimeStrategy restartBackoffTimeStrategy,
            final ExecutionOperations executionOperations,
            final ExecutionVertexVersioner executionVertexVersioner,
            final ExecutionSlotAllocatorFactory executionSlotAllocatorFactory,
            long initializationTimestamp,
            final ComponentMainThreadExecutor mainThreadExecutor,
            final JobStatusListener jobStatusListener,
            final Collection<FailureEnricher> failureEnrichers,
            final ExecutionGraphFactory executionGraphFactory,
            final ShuffleMaster<?> shuffleMaster,
            final Time rpcTimeout,
            final VertexParallelismStore vertexParallelismStore,
            final ExecutionDeployer.Factory executionDeployerFactory,
            final BlocklistOperations blocklistOperations,
            final JobRecoveryHandler jobRecoveryHandler,
            final RequestSlotMatchingStrategy requestSlotMatchingStrategy)
            throws Exception {

        super(
                log,
                jobGraph,
                ioExecutor,
                jobMasterConfiguration,
                checkpointsCleaner,
                checkpointRecoveryFactory,
                jobManagerJobMetricGroup,
                executionVertexVersioner,
                initializationTimestamp,
                mainThreadExecutor,
                jobStatusListener,
                executionGraphFactory,
                vertexParallelismStore,
                blocklistOperations);

        this.log = log;

        this.delayExecutor = checkNotNull(delayExecutor);
        this.userCodeLoader = checkNotNull(userCodeLoader);
        this.executionOperations = checkNotNull(executionOperations);
        this.shuffleMaster = checkNotNull(shuffleMaster);

        this.reservedAllocationRefCounters = new HashMap<>();
        this.reservedAllocationByExecutionVertex = new HashMap<>();

        this.failoverStrategy =
                failoverStrategyFactory.create(
                        getSchedulingTopology(),
                        getResultPartitionAvailabilityChecker(),
                        jobMasterConfiguration);
        log.info(
                "Using failover strategy {} for {} ({}).",
                failoverStrategy,
                jobGraph.getName(),
                jobGraph.getJobID());

        final Context taskFailureCtx =
                DefaultFailureEnricherContext.forTaskFailure(
                        jobGraph.getJobID(),
                        jobGraph.getName(),
                        jobManagerJobMetricGroup,
                        ioExecutor,
                        userCodeLoader);

        final Context globalFailureCtx =
                DefaultFailureEnricherContext.forGlobalFailure(
                        jobGraph.getJobID(),
                        jobGraph.getName(),
                        jobManagerJobMetricGroup,
                        ioExecutor,
                        userCodeLoader);

        this.executionFailureHandler =
                new ExecutionFailureHandler(
                        getSchedulingTopology(),
                        failoverStrategy,
                        restartBackoffTimeStrategy,
                        mainThreadExecutor,
                        failureEnrichers,
                        taskFailureCtx,
                        globalFailureCtx);

        this.requestSlotMatchingStrategy = Preconditions.checkNotNull(requestSlotMatchingStrategy);
        this.schedulingStrategy =
                schedulingStrategyFactory.createInstance(this, getSchedulingTopology());

        this.executionSlotAllocator =
                checkNotNull(executionSlotAllocatorFactory)
                        .createInstance(new DefaultExecutionSlotAllocationContext());

        this.verticesWaitingForRestart = new HashSet<>();
        startUpAction.accept(mainThreadExecutor);

        this.executionDeployer =
                executionDeployerFactory.createInstance(
                        log,
                        executionSlotAllocator,
                        executionOperations,
                        executionVertexVersioner,
                        rpcTimeout,
                        this::startReserveAllocation,
                        mainThreadExecutor);

        this.jobRecoveryHandler = jobRecoveryHandler;
        this.restartStrategyOnResultConsumable =
                new RestartPipelinedRegionFailoverStrategy.Factory()
                        .create(
                                getSchedulingTopology(),
                                getResultPartitionAvailabilityChecker(),
                                jobMasterConfiguration);
        this.restartStrategyNotOnResultConsumable =
                new RestartPipelinedRegionFailoverStrategy.Factory()
                        .create(getSchedulingTopology(), ignored -> true, jobMasterConfiguration);
        this.delayCheckExecutionStateTimeout =
                jobMasterConfiguration.get(
                        JobManagerOptions.TIMEOUT_CHECK_EXECUTION_STATE_ON_LOST_RESOURCE);
    }

    // ------------------------------------------------------------------------
    // SchedulerNG
    // ------------------------------------------------------------------------

    @Override
    protected long getNumberOfRestarts() {
        return executionFailureHandler.getNumberOfRestarts();
    }

    @Override
    protected long getNumberOfIncrementRestarts() {
        return executionFailureHandler.getNumberOfIncrementRestarts();
    }

    @Override
    protected void cancelAllPendingSlotRequestsInternal() {
        getSchedulingTopology()
                .getVertices()
                .forEach(ev -> cancelAllPendingSlotRequestsForVertex(ev.getId()));
    }

    @Override
    protected void startSchedulingInternal() {
        initializeJobRecoveryHandler();
        if (jobRecoveryHandler.needRecover()) {
            log.info("Start to recover failed job");
            jobRecoveryHandler.startRecovering();
        } else {
            // Streaming job is scheduled for first time
            startSchedulingWithStrategy();
        }
    }

    public void initializeJobRecoveryHandler() {
        jobRecoveryHandler.initialize(new DefaultJobRecoveryContext());
    }

    protected void startSchedulingWithStrategy() {
        log.info(
                "Starting scheduling with scheduling strategy [{}]",
                schedulingStrategy.getClass().getName());
        transitionToRunning();
        schedulingStrategy.startScheduling();
    }

    @Override
    protected void onTaskFinished(final Execution execution, final IOMetrics ioMetrics) {
        handleTaskFinished(execution, ioMetrics);
        if (!isRecovering()) {
            jobRecoveryHandler.onExecutionFinished(execution.getVertex().getID());
        }
    }

    protected void handleTaskFinished(final Execution execution, final IOMetrics ioMetrics) {
        checkState(execution.getState() == ExecutionState.FINISHED);

        final ExecutionVertexID executionVertexId = execution.getVertex().getID();
        // once a task finishes, it will release the assigned allocation/slot and no longer
        // needs it. Therefore, it should stop reserving the slot so that other tasks are
        // possible to use the slot. Ideally, the `stopReserveAllocation` should happen
        // along with the release slot process. However, that process is hidden in the depth
        // of the ExecutionGraph, so we currently do it in DefaultScheduler after that process
        // is done.
        stopReserveAllocation(executionVertexId);

        schedulingStrategy.onExecutionStateChange(executionVertexId, ExecutionState.FINISHED);
    }

    @Override
    protected void onTaskFailed(final Execution execution) {
        checkState(execution.getState() == ExecutionState.FAILED);
        checkState(execution.getFailureInfo().isPresent());

        final Throwable error =
                execution.getFailureInfo().get().getException().deserializeError(userCodeLoader);
        handleTaskFailure(
                execution,
                maybeTranslateToClusterDatasetException(error, execution.getVertex().getID()));
    }

    @Override
    protected void resetForNewExecutions(Collection<ExecutionVertexID> vertices) {
        resetForNewExecutions(vertices, false);
    }

    private void resetForNewExecutions(Collection<ExecutionVertexID> vertices, boolean skipNotify) {
        super.resetForNewExecutions(vertices);
        if (!skipNotify && !isRecovering()) {
            jobRecoveryHandler.onExecutionVertexReset(vertices);
        }
    }

    @Override
    public void onJobRunIntoUnRecoverable() {
        isAllTasksRunningOrFinished = false;
        jobRecoveryHandler.onJobRunIntoUnRecoverable();
    }

    @Override
    public void onAllTasksRunningOrFinished() {
        isAllTasksRunningOrFinished = true;
        jobRecoveryHandler.onAllTasksRunningOrFinished();
    }

    @Override
    public boolean doubleCheckAllTasksRunningOrFinished() {
        if (!isAllTasksRunningOrFinished) {
            if (jobRecoveryHandler.needRecover()) {
                isAllTasksRunningOrFinished = true;
            }
        }
        return isAllTasksRunningOrFinished;
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        // stop job event manager.
        jobRecoveryHandler.stop(requestJobStatus().isGloballyTerminalState());
        return super.closeAsync();
    }

    @Override
    public void operateIfAllTasksRunningOrFinished() {
        if (wholeGraphRunningOrFinished()) {
            log.info("All tasks running or finished.");
            onAllTasksRunningOrFinished();
        }
    }

    public boolean wholeGraphRunningOrFinished() {
        boolean allFinished = true;
        for (ExecutionVertex executionVertex : getExecutionGraph().getAllExecutionVertices()) {
            if (executionVertex.getExecutionState() != ExecutionState.RUNNING
                    && executionVertex.getExecutionState() != ExecutionState.FINISHED) {
                return false;
            } else {
                if (executionVertex.getExecutionState() == ExecutionState.RUNNING) {
                    allFinished = false;
                }
            }
        }
        if (allFinished) {
            log.info("All tasks finished.");
        }
        return !allFinished;
    }

    private boolean isRecovering() {
        return jobRecoveryHandler.isRecovering();
    }

    @Override
    public Map<ExecutionVertexID, LogicalSlot> recoverSlots(
            Map<ExecutionVertexID, TaskExecutionInfo> tasks,
            TaskManagerLocation location,
            TaskManagerGateway taskManagerGateway) {
        Preconditions.checkState(isRecovering());
        try {
            return executionSlotAllocator.recoverSharedSlot(tasks, location, taskManagerGateway);
        } catch (Throwable t) {
            log.warn("Recover slots from taskmanager: {} failed, restart them later.", location, t);
        }
        return Collections.emptyMap();
    }

    @Override
    public void recoverDeployments(Set<ExecutionAttemptID> vertices, ResourceID taskManagerId) {
        for (ExecutionAttemptID attemptID : vertices) {
            ExecutionJobVertex ejv = getExecutionGraph().getJobVertex(attemptID.getJobVertexId());
            ExecutionVertex ev = ejv.getTaskVertices()[attemptID.getSubtaskIndex()];
            ev.getCurrentExecutions()
                    .forEach(
                            execution -> {
                                log.info(
                                        "trying to recover deployment {}, execution is {}",
                                        attemptID,
                                        execution);
                                execution.recoverAttempt(attemptID);
                                execution
                                        .getVertex()
                                        .notifyPendingDeployment(execution, taskManagerId);
                                execution.getVertex().notifyCompletedDeployment(execution);
                            });
        }
    }

    @Override
    public Map<OperatorID, Boolean> getCoordinatorRecoverableMap() {
        return operatorCoordinatorHandler.getCoordinatorRecoverableMap();
    }

    protected void handleTaskFailure(
            final Execution failedExecution, @Nullable final Throwable error) {
        maybeRestartTasks(recordTaskFailure(failedExecution, error));
    }

    protected FailureHandlingResult recordTaskFailure(
            final Execution failedExecution, @Nullable final Throwable error) {
        final long timestamp = System.currentTimeMillis();
        setGlobalFailureCause(error, timestamp);
        notifyCoordinatorsAboutTaskFailure(failedExecution, error);
        addBlockedTaskManagersToBlocklist(failedExecution, error);

        return executionFailureHandler.getFailureHandlingResult(failedExecution, error, timestamp);
    }

    private void addBlockedTaskManagersToBlocklist(
            final Execution failedExecution, @Nullable final Throwable error) {
        CompletableFuture<TaskManagerLocation> taskManagerLocationFuture =
                failedExecution.getTaskManagerLocationFuture();
        if (!taskManagerLocationFuture.isDone()) {
            log.error(
                    "The failed execution {} was not deployed on a taskmanager",
                    failedExecution,
                    error);
            return;
        }

        taskManagerLocationFuture.thenAccept(
                taskManagerLocation -> {
                    final List<BlockedTaskManager> blockedTaskManagers = new ArrayList<>();
                    String cause =
                            error != null
                                    ? error.toString()
                                    : failedExecution.getVertex().getTaskNameWithSubtaskIndex()
                                            + " failed";
                    long endTimeStamp =
                            System.currentTimeMillis() + blocklistTimeoutDuration.toMillis();
                    blockedTaskManagers.add(
                            new BlockedTaskManager(
                                    taskManagerLocation.getNodeId(),
                                    taskManagerLocation.getResourceID(),
                                    cause,
                                    endTimeStamp,
                                    BlocklistContext.BlockedType.PENDING));

                    Optional<TransportException> transportException =
                            ExceptionUtils.findThrowable(error, TransportException.class);
                    // Special handling TransportException for blocking peer to peer node
                    if (transportException.isPresent()) {
                        ConnectionID connectionID = transportException.get().getConnectionID();
                        blockedTaskManagers.add(
                                new BlockedTaskManager(
                                        connectionID.getAddress().getHostString(),
                                        connectionID.getResourceID(),
                                        cause,
                                        endTimeStamp,
                                        BlocklistContext.BlockedType.PENDING));
                    }

                    blocklistOperations.addNewBlockedTaskManagers(blockedTaskManagers);
                });
    }

    private Throwable maybeTranslateToClusterDatasetException(
            @Nullable Throwable cause, ExecutionVertexID failedVertex) {
        if (!(cause instanceof PartitionException)) {
            return cause;
        }

        final List<IntermediateDataSetID> intermediateDataSetIdsToConsume =
                getExecutionJobVertex(failedVertex.getJobVertexId())
                        .getJobVertex()
                        .getIntermediateDataSetIdsToConsume();
        final IntermediateResultPartitionID failedPartitionId =
                ((PartitionException) cause).getPartitionId().getPartitionId();

        if (!intermediateDataSetIdsToConsume.contains(
                failedPartitionId.getIntermediateDataSetID())) {
            return cause;
        }

        return new ClusterDatasetCorruptedException(
                cause, Collections.singletonList(failedPartitionId.getIntermediateDataSetID()));
    }

    protected void notifyCoordinatorsAboutTaskFailure(
            final Execution execution, @Nullable final Throwable error) {
        final ExecutionJobVertex jobVertex = execution.getVertex().getJobVertex();
        final int subtaskIndex = execution.getParallelSubtaskIndex();
        final int attemptNumber = execution.getAttemptNumber();

        jobVertex
                .getOperatorCoordinators()
                .forEach(c -> c.executionAttemptFailed(subtaskIndex, attemptNumber, error));
    }

    @Override
    public void handleGlobalFailure(final Throwable error) {
        final long timestamp = System.currentTimeMillis();
        setGlobalFailureCause(error, timestamp);

        log.info("Trying to recover from a global failure.", error);
        final FailureHandlingResult failureHandlingResult =
                executionFailureHandler.getGlobalFailureHandlingResult(error, timestamp);
        maybeRestartTasks(failureHandlingResult);
    }

    protected void maybeRestartTasks(final FailureHandlingResult failureHandlingResult) {
        if (failureHandlingResult.canRestart()) {
            restartTasksWithDelay(failureHandlingResult);
        } else {
            failJob(
                    failureHandlingResult.getError(),
                    failureHandlingResult.getTimestamp(),
                    failureHandlingResult.getFailureLabels());
        }
    }

    protected void restartTasksWithDelay(final FailureHandlingResult failureHandlingResult) {
        if (!failureHandlingResult.canRestart()) {
            log.warn(
                    "The failure handling result was not restartable.",
                    failureHandlingResult.getError());
            return;
        }

        final Set<ExecutionVertexID> verticesToRestart =
                failureHandlingResult.getVerticesToRestart();

        final Set<ExecutionVertexVersion> executionVertexVersions =
                new HashSet<>(
                        executionVertexVersioner
                                .recordVertexModifications(verticesToRestart)
                                .values());
        final boolean globalRecovery = failureHandlingResult.isGlobalFailure();

        if (globalRecovery) {
            log.info(
                    "{} tasks will be restarted to recover from a global failure.",
                    verticesToRestart.size());
        } else if (failureHandlingResult.getFailedExecution().isPresent()) {
            log.info(
                    "{} tasks will be restarted to recover the failed task {}.",
                    verticesToRestart.size(),
                    failureHandlingResult.getFailedExecution().get().getAttemptId());
        } else {
            log.info(
                    "{} tasks will be restarted caused by ",
                    verticesToRestart.size(),
                    failureHandlingResult.getError());
        }

        addVerticesToRestartPending(verticesToRestart);

        final CompletableFuture<?> cancelFuture = cancelTasksAsync(verticesToRestart);

        archiveFromFailureHandlingResult(
                createFailureHandlingResultSnapshot(failureHandlingResult));
        delayExecutor.schedule(
                () ->
                        FutureUtils.assertNoException(
                                cancelFuture.thenRunAsync(
                                        () -> restartTasks(executionVertexVersions, globalRecovery),
                                        getMainThreadExecutor())),
                failureHandlingResult.getRestartDelayMS(),
                TimeUnit.MILLISECONDS);
    }

    protected FailureHandlingResultSnapshot createFailureHandlingResultSnapshot(
            final FailureHandlingResult failureHandlingResult) {
        return FailureHandlingResultSnapshot.create(
                failureHandlingResult, id -> getExecutionVertex(id).getCurrentExecutions());
    }

    private void addVerticesToRestartPending(final Set<ExecutionVertexID> verticesToRestart) {
        verticesWaitingForRestart.addAll(verticesToRestart);
        transitionExecutionGraphState(JobStatus.RUNNING, JobStatus.RESTARTING);
        setLastRestartingTimestamp();
    }

    private void removeVerticesFromRestartPending(final Set<ExecutionVertexID> verticesToRestart) {
        verticesWaitingForRestart.removeAll(verticesToRestart);
        if (verticesWaitingForRestart.isEmpty()) {
            transitionExecutionGraphState(JobStatus.RESTARTING, JobStatus.RUNNING);
        }
    }

    private void restartTasks(
            final Set<ExecutionVertexVersion> executionVertexVersions,
            final boolean isGlobalRecovery) {
        final Set<ExecutionVertexID> verticesToRestart =
                executionVertexVersioner.getUnmodifiedExecutionVertices(executionVertexVersions);

        if (verticesToRestart.isEmpty()) {
            return;
        }

        removeVerticesFromRestartPending(verticesToRestart);

        resetForNewExecutions(verticesToRestart);
        resetRunningTasksCounter();
        try {
            restoreState(verticesToRestart, isGlobalRecovery);
        } catch (Throwable t) {
            handleGlobalFailure(t);
            return;
        }

        schedulingStrategy.restartTasks(verticesToRestart);
    }

    private CompletableFuture<?> cancelTasksAsync(final Set<ExecutionVertexID> verticesToRestart) {
        // Set the restarting flag to true to avoid that the resource declaration decrease
        setTaskRestartingBeforeCancelTask(verticesToRestart);

        // clean up all the related pending requests to avoid that immediately returned slot
        // is used to fulfill the pending requests of these tasks
        cancelAllPendingSlotRequestsForVertices(verticesToRestart);

        final List<CompletableFuture<?>> cancelFutures =
                verticesToRestart.stream()
                        .map(this::cancelExecutionVertex)
                        .collect(Collectors.toList());

        return FutureUtils.combineAll(cancelFutures);
    }

    private CompletableFuture<?> cancelExecutionVertex(final ExecutionVertexID executionVertexId) {
        return FutureUtils.combineAll(
                getExecutionVertex(executionVertexId).getCurrentExecutions().stream()
                        .map(this::cancelExecution)
                        .collect(Collectors.toList()));
    }

    protected CompletableFuture<?> cancelExecution(final Execution execution) {
        notifyCoordinatorOfCancellation(execution);
        return executionOperations.cancel(execution);
    }

    private void cancelAllPendingSlotRequestsForVertices(
            final Set<ExecutionVertexID> executionVertices) {
        executionVertices.forEach(this::cancelAllPendingSlotRequestsForVertex);
    }

    protected void cancelAllPendingSlotRequestsForVertex(
            final ExecutionVertexID executionVertexId) {
        getExecutionVertex(executionVertexId)
                .getCurrentExecutions()
                .forEach(e -> executionSlotAllocator.cancel(e.getAttemptId()));
    }

    private void setTaskRestartingBeforeCancelTask(final Set<ExecutionVertexID> executionVertices) {
        executionVertices.forEach(
                executionVertexId ->
                        getExecutionVertex(executionVertexId)
                                .getCurrentExecutions()
                                .forEach(
                                        e ->
                                                executionSlotAllocator
                                                        .setTaskRestartingOfSlotRequestId(
                                                                e.getAttemptId(), true)));
    }

    private Execution getCurrentExecutionOfVertex(ExecutionVertexID executionVertexId) {
        return getExecutionVertex(executionVertexId).getCurrentExecutionAttempt();
    }

    public void evictTasksOnBlockedTaskManager(Collection<ResourceID> resourceIds) {
        if (CollectionUtil.isNullOrEmpty(resourceIds)) {
            return;
        }

        Set<ExecutionVertexID> executionsToRestart = new HashSet<>();
        for (ExecutionVertex executionVertex : getExecutionGraph().getAllExecutionVertices()) {
            if (executionsToRestart.contains(executionVertex.getID())) {
                continue;
            }

            if (executionVertex.getCurrentAssignedResourceLocation() != null
                    && resourceIds.contains(
                            executionVertex.getCurrentAssignedResourceLocation().getResourceID())) {
                executionsToRestart.addAll(
                        failoverStrategy.getTasksNeedingRestart(
                                executionVertex.getID(),
                                new FlinkException(
                                        "Get all tasks that need to be restarted due to the restart of a task on blocked resource.")));
            }
        }

        if (CollectionUtil.isNullOrEmpty(executionsToRestart)) {
            log.info("Not found executions to evict on blocked resourceIds {}", resourceIds);
            return;
        }

        restartTasksWithDelay(
                executionFailureHandler.buildFailureHandlingResultWithTasks(
                        executionsToRestart,
                        new FlinkException(
                                "Evict the task for it deployed on blocked resources: "
                                        + resourceIds),
                        System.currentTimeMillis()));
    }

    @Override
    public void delayCheckExecutionStateTerminal(
            ResourceID resourceID, Exception cause, Function<JobID, Boolean> hasLeaderShip) {
        Set<Execution> needCheckExecutions = new HashSet<>();
        for (ExecutionVertex executionVertex : getExecutionGraph().getAllExecutionVertices()) {
            if (needCheckExecutions.contains(executionVertex.getCurrentExecutionAttempt())) {
                continue;
            }

            if (executionVertex.getCurrentAssignedResourceLocation() != null
                    && resourceID.equals(
                            executionVertex.getCurrentAssignedResourceLocation().getResourceID())
                    && !executionVertex.getExecutionState().isTerminal()) {
                needCheckExecutions.add(executionVertex.getCurrentExecutionAttempt());
            }
        }

        delayExecutor.schedule(
                () -> {
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    if (!hasLeaderShip.apply(getJobGraph().getJobID())) {
                                        log.error(
                                                "The leader is lost, stop to check the execution state, job id {}.",
                                                getJobGraph().getJobID());
                                        return;
                                    }
                                } catch (Exception e) {
                                    log.error(
                                            "Could not fetch leader information when checking the execution state, job id {}.",
                                            getJobGraph().getJobID(),
                                            e);
                                }

                                needCheckExecutions.forEach(
                                        oldExecution -> {
                                            Execution newExecution =
                                                    oldExecution
                                                            .getVertex()
                                                            .getCurrentExecutionAttempt();
                                            if (oldExecution
                                                            .getAttemptId()
                                                            .equals(newExecution.getAttemptId())
                                                    && !newExecution.getState().isTerminal()) {
                                                log.error(
                                                        "The execution {} state is not terminal where deployed on a lost resource {}.",
                                                        newExecution,
                                                        resourceID,
                                                        cause);
                                                newExecution.fail(cause);
                                            }
                                        });
                            },
                            getMainThreadExecutor());
                },
                delayCheckExecutionStateTimeout.toMillis(),
                TimeUnit.MILLISECONDS);
    }

    // ------------------------------------------------------------------------
    // SchedulerOperations
    // ------------------------------------------------------------------------

    @Override
    public void allocateSlotsAndDeploy(final List<ExecutionVertexID> verticesToDeploy) {
        final Map<ExecutionVertexID, ExecutionVertexVersion> requiredVersionByVertex =
                executionVertexVersioner.recordVertexModifications(verticesToDeploy);

        final List<Execution> executionsToDeploy =
                verticesToDeploy.stream()
                        .map(this::getCurrentExecutionOfVertex)
                        .collect(Collectors.toList());

        executionDeployer.allocateSlotsAndDeploy(executionsToDeploy, requiredVersionByVertex);
    }

    private void startReserveAllocation(
            ExecutionVertexID executionVertexId, AllocationID newAllocation) {

        // stop the previous allocation reservation if there is one
        stopReserveAllocation(executionVertexId);

        reservedAllocationByExecutionVertex.put(executionVertexId, newAllocation);
        reservedAllocationRefCounters.compute(
                newAllocation, (ignored, oldCount) -> oldCount == null ? 1 : oldCount + 1);
    }

    private void stopReserveAllocation(ExecutionVertexID executionVertexId) {
        final AllocationID priorAllocation =
                reservedAllocationByExecutionVertex.remove(executionVertexId);
        if (priorAllocation != null) {
            reservedAllocationRefCounters.compute(
                    priorAllocation, (ignored, oldCount) -> oldCount > 1 ? oldCount - 1 : null);
        }
    }

    private void notifyCoordinatorOfCancellation(Execution execution) {
        // this method makes a best effort to filter out duplicate notifications, meaning cases
        // where the coordinator was already notified for that specific task
        // we don't notify if the task is already FAILED, CANCELLING, or CANCELED
        final ExecutionState currentState = execution.getState();
        if (currentState == ExecutionState.FAILED
                || currentState == ExecutionState.CANCELING
                || currentState == ExecutionState.CANCELED) {
            return;
        }

        notifyCoordinatorsAboutTaskFailure(execution, null);
    }

    public ResourceCounter getRequiredResources() {
        return executionSlotAllocator.getRequiredResources();
    }

    public CompletableFuture<Collection<SlotRequestId>> preAllocateSlots(
            ResourceCounter requiredResourceCounter, Time timeout) {
        return executionSlotAllocator.preAllocateSlots(requiredResourceCounter, timeout);
    }

    /**
     * Trigger an explicit restore after hot-update trigger a checkpoint
     *
     * <p>In order to avoid inconsistent status caused by triggering two restores during the hot
     * update process, this method will reset some status which in order to simply mocks the process
     * of handling global failover when the job is in the created state.
     *
     * <p>Firstly, cancel all executions. Secondly, reset the execution of the whole job tasks to
     * new executions. Thirdly, explicitly trigger a checkpoint restore.
     *
     * <p>Note that this method is only used after the hot update creates a new scheduler and
     * trigger a checkpoint.
     */
    public void explicitlyRestoreAfterHotUpdateCreateNewScheduler() throws Exception {
        // First, we change the old execution to terminal state to allow reset new executions
        IterableUtils.toStream(getExecutionGraph().getAllExecutionVertices())
                .map(ExecutionVertex::getCurrentExecutionAttempt)
                .forEach(
                        execution -> {
                            // to avoid too much cancel logs, here we close the execution state
                            // transition logs
                            execution.setSilenceLog(true);
                            executionOperations.cancel(execution);
                            execution.setSilenceLog(false);
                        });

        // Second, we reset new executions
        resetForNewExecutions(
                IterableUtils.toStream(getExecutionGraph().getAllExecutionVertices())
                        .map(ExecutionVertex::getID)
                        .collect(Collectors.toSet()),
                true);

        // Third, we explicitly trigger a restore
        DefaultExecutionGraphFactory.tryRestoreExecutionGraph(
                getExecutionGraph(), getJobGraph().getSavepointRestoreSettings(), userCodeLoader);
    }

    public Optional<String> retainLatestCheckpointAndGetExternalPointer() {
        CheckpointCoordinator checkpointCoordinator =
                getExecutionGraph().getCheckpointCoordinator();
        if (checkpointCoordinator != null) {
            return checkpointCoordinator.retainLatestCheckpointAndGetExternalPointer();
        }
        return Optional.empty();
    }

    public void releasePreAllocatedSlots(Collection<SlotRequestId> slotRequestIds) {
        slotRequestIds.forEach(executionSlotAllocator::releaseSlotForUpdate);
    }

    public Set<ResourceID> updatePreferredLocations(
            Map<ExecutionVertexID, Map<TaskManagerLocation, Long>> preferredLocationWeights,
            TaskManagerReservationInfo taskManagerReservationInfo) {
        return executionSlotAllocator.updatePreferredLocations(
                taskManagerReservationInfo,
                preferredLocationWeights::get,
                (executionVertexId, taskManagerLocation, allocationId) -> {
                    getExecutionVertex(executionVertexId)
                            .setLatestPriorSlotAllocation(taskManagerLocation, allocationId);
                    startReserveAllocation(executionVertexId, allocationId);
                });
    }

    private class DefaultExecutionSlotAllocationContext implements ExecutionSlotAllocationContext {

        @Override
        public ResourceProfile getResourceProfile(final ExecutionVertexID executionVertexId) {
            return getExecutionVertex(executionVertexId).getResourceProfile();
        }

        @Override
        public Optional<AllocationID> findPriorAllocationId(
                final ExecutionVertexID executionVertexId) {
            return getExecutionVertex(executionVertexId).findLastAllocation();
        }

        @Override
        public SchedulingTopology getSchedulingTopology() {
            return DefaultScheduler.this.getSchedulingTopology();
        }

        @Override
        public Set<SlotSharingGroup> getLogicalSlotSharingGroups() {
            return getJobGraph().getSlotSharingGroups();
        }

        @Override
        public Set<CoLocationGroup> getCoLocationGroups() {
            return getJobGraph().getCoLocationGroups();
        }

        @Override
        public Collection<ConsumedPartitionGroup> getConsumedPartitionGroups(
                ExecutionVertexID executionVertexId) {
            return inputsLocationsRetriever.getConsumedPartitionGroups(executionVertexId);
        }

        @Override
        public Collection<ExecutionVertexID> getProducersOfConsumedPartitionGroup(
                ConsumedPartitionGroup consumedPartitionGroup) {
            return inputsLocationsRetriever.getProducersOfConsumedPartitionGroup(
                    consumedPartitionGroup);
        }

        @Override
        public Optional<CompletableFuture<TaskManagerLocation>> getTaskManagerLocation(
                ExecutionVertexID executionVertexId) {
            return inputsLocationsRetriever.getTaskManagerLocation(executionVertexId);
        }

        @Override
        public Optional<TaskManagerLocation> getStateLocation(ExecutionVertexID executionVertexId) {
            return stateLocationRetriever.getStateLocation(executionVertexId);
        }

        @Override
        public Set<AllocationID> getReservedAllocations() {
            return reservedAllocationRefCounters.keySet();
        }

        @Override
        public int getNumSlotsPerTaskManager() {
            return jobMasterConfiguration.get(TaskManagerOptions.NUM_TASK_SLOTS);
        }

        @Override
        public RequestSlotMatchingStrategy getRequestSlotMatchingStrategy() {
            return requestSlotMatchingStrategy;
        }

        @Override
        public Configuration getJobConfiguration() {
            return jobMasterConfiguration;
        }

        @Override
        public ComponentMainThreadExecutor getMainThreadExecutor() {
            return DefaultScheduler.this.getMainThreadExecutor();
        }
    }

    private class DefaultJobRecoveryContext implements JobRecoveryContext {

        @Override
        public ExecutionGraph getExecutionGraph() {
            return DefaultScheduler.this.getExecutionGraph();
        }

        @Override
        public ShuffleMaster<?> getShuffleMaster() {
            return shuffleMaster;
        }

        @Override
        public Set<ExecutionVertexID> getTasksNeedingRestart(
                ExecutionVertexID vertexId, boolean considerResultConsumable) {
            if (considerResultConsumable) {
                return restartStrategyOnResultConsumable.getTasksNeedingRestart(vertexId, null);
            } else {
                return restartStrategyNotOnResultConsumable.getTasksNeedingRestart(vertexId, null);
            }
        }

        @Override
        public ComponentMainThreadExecutor getMainThreadExecutor() {
            return DefaultScheduler.this.getMainThreadExecutor();
        }

        @Override
        public void resetVerticesInRecovering(Set<ExecutionVertexID> verticesToReset)
                throws Exception {
            for (ExecutionVertexID executionVertexID : verticesToReset) {
                notifyCoordinatorsAboutTaskFailure(
                        getExecutionVertex(executionVertexID).getCurrentExecutionAttempt(), null);
            }
            resetForNewExecutions(verticesToReset);
            restoreState(verticesToReset, false);
        }

        @Override
        public void onRecoveringFinished(Set<JobVertexID> jobVerticesWithUnRecoveredCoordinators) {
            // do nothing
        }

        @Override
        public void onRecoveringFailed() {
            handleGlobalFailure(
                    new FlinkRuntimeException("Recover failed from JM failover, fail global."));
        }

        @Override
        public void failJob(
                Throwable cause,
                long timestamp,
                CompletableFuture<Map<String, String>> failureLabels) {
            DefaultScheduler.this.failJob(cause, timestamp, failureLabels);
        }

        @Override
        public void onTasksMissing(Set<ExecutionVertexID> tasksMissing) {
            log.debug(
                    "Fail missing tasks {} due to timeout occurred during fetching them.",
                    tasksMissing);
            getExecutionGraph()
                    .getVerticesTopologically()
                    .forEach(
                            executionJobVertex -> {
                                tasksMissing.stream()
                                        .filter(
                                                task ->
                                                        task.getJobVertexId()
                                                                .equals(
                                                                        executionJobVertex
                                                                                .getJobVertexId()))
                                        .forEach(
                                                task -> {
                                                    List<Execution> executions =
                                                            getExecutionGraph()
                                                                    .getRegisteredExecutions()
                                                                    .values().stream()
                                                                    .filter(
                                                                            e ->
                                                                                    e.getVertex()
                                                                                            .getID()
                                                                                            .equals(
                                                                                                    task))
                                                                    .collect(Collectors.toList());
                                                    for (Execution execution : executions) {
                                                        updateTaskExecutionState(
                                                                new TaskExecutionState(
                                                                        execution.getAttemptId(),
                                                                        ExecutionState.FAILED,
                                                                        new FlinkException(
                                                                                String.format(
                                                                                        "Execution %s can't be recovered in master recovery, fail it to reschedule.",
                                                                                        execution
                                                                                                .getAttemptId()))));
                                                    }
                                                });
                            });
        }

        @Override
        public void onTasksUnknown(
                JobID jobID, Map<ResourceID, Set<ExecutionAttemptID>> unknownTasks) {
            getShuffleMaster().onTasksUnknown(jobID, unknownTasks);
        }

        @Override
        public void recoverScheduledRegions(Set<ExecutionVertexID> verticesRecovered) {
            schedulingStrategy.recoverScheduledRegions(verticesRecovered);
        }

        @Override
        public void onAllTasksRunningOrFinished() {
            DefaultScheduler.this.onAllTasksRunningOrFinished();
        }

        @Override
        public boolean isAllTasksRunningOrFinished() {
            return DefaultScheduler.this.wholeGraphRunningOrFinished();
        }
    }
}
