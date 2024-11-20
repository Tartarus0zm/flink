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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.failure.FailureEnricherUtils;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.jobmaster.event.ExecutionJobVertexInitializedEvent;
import org.apache.flink.runtime.jobmaster.event.ExecutionVertexFinishedEvent;
import org.apache.flink.runtime.jobmaster.event.ExecutionVertexResetEvent;
import org.apache.flink.runtime.jobmaster.event.JobEvent;
import org.apache.flink.runtime.jobmaster.event.JobEventManager;
import org.apache.flink.runtime.jobmaster.event.JobEventReplayHandler;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinatorHolder;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.state.RecoverableFromMasterFailover;
import org.apache.flink.runtime.taskexecutor.TaskExecutionInfo;

import org.apache.flink.shaded.guava31.com.google.common.collect.Sets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/** Default implementation of {@link JobRecoveryHandler} and {@link JobEventReplayHandler}. */
public class DefaultJobRecoveryHandler implements JobRecoveryHandler, JobEventReplayHandler {

    private final Logger log = LoggerFactory.getLogger(getClass());

    protected final JobEventManager jobEventManager;

    protected JobRecoveryContext context;

    protected final Map<ExecutionVertexID, ExecutionVertexFinishedEvent>
            executionVertexFinishedEventMap = new LinkedHashMap<>();

    protected final List<ExecutionJobVertexInitializedEvent> jobVertexInitializedEvents =
            new ArrayList<>();

    private final Duration previousWorkerRecoveryTimeout;

    @VisibleForTesting public static final String ALL_TASKS_RUNNING = "ALL_TASKS_RUNNING";

    /**
     * A set of JobVertex Ids associated with JobVertices whose operatorCoordinators did not
     * successfully recover. And if any execution within these job vertices needs to be restarted in
     * the future, all other executions within the same vertex must also be restarted to ensure the
     * consistency and correctness of the state.
     */
    protected final Set<JobVertexID> jobVerticesWithUnRecoveredCoordinators = new HashSet<>();

    public DefaultJobRecoveryHandler(
            JobEventManager jobEventManager, Configuration jobMasterConfiguration) {
        this.jobEventManager = jobEventManager;

        this.previousWorkerRecoveryTimeout =
                jobMasterConfiguration.get(
                        ExecutionOptions.JOB_RECOVERY_PREVIOUS_WORKER_RECOVERY_TIMEOUT);
    }

    @Override
    public void initialize(JobRecoveryContext context) {
        this.context = checkNotNull(context);
        try {
            jobEventManager.start();
        } catch (Throwable throwable) {
            context.failJob(
                    throwable,
                    System.currentTimeMillis(),
                    FailureEnricherUtils.EMPTY_FAILURE_LABELS);
        }
    }

    @Override
    public void stop(boolean cleanUp) {
        jobEventManager.stop(cleanUp);
    }

    @Override
    public void startRecovering() {
        context.getMainThreadExecutor().assertRunningInMainThread();

        startRecoveringInternal();

        // notify the shuffle master the recovery process has started and try to fetch task
        // execution info
        context.getShuffleMaster()
                .notifyTaskRecoveryStarted(context.getExecutionGraph().getJobID());

        if (!jobEventManager.replay(this)) {
            log.warn(
                    "Fail to replay log for {}, will start the job as a new one.",
                    context.getExecutionGraph().getJobID());
            recoverFailed();
            return;
        }
        log.info("Replay all job events successfully.");

        recoverTasks()
                .whenComplete(
                        (ignored, throwable) -> {
                            if (throwable != null) {
                                log.warn("Exception occurred, failed recovering.", throwable);
                                recoverFailed();
                            }
                            try {
                                recoverFinished();
                            } catch (Exception exception) {
                                log.warn("Failed to finish recovering.", exception);
                                recoverFailed();
                            }
                        });
    }

    @Override
    public boolean needRecover() {
        return jobEventManager.hasEmptyEvent(ALL_TASKS_RUNNING);
    }

    @Override
    public boolean isRecovering() {
        return context.getExecutionGraph().getState() == JobStatus.RECONCILING;
    }

    protected void startRecoveringInternal() {
        log.info("Try to recover status from previously failed job master.");
        context.getExecutionGraph().transitionState(JobStatus.CREATED, JobStatus.RECONCILING);
    }

    @Override
    public void startReplay() {
        // do nothing.
    }

    @Override
    public void replayOneEvent(JobEvent jobEvent) {
        if (jobEvent instanceof ExecutionVertexFinishedEvent) {
            ExecutionVertexFinishedEvent event = (ExecutionVertexFinishedEvent) jobEvent;
            executionVertexFinishedEventMap.put(event.getExecutionVertexId(), event);
        } else if (jobEvent instanceof ExecutionVertexResetEvent) {
            ExecutionVertexResetEvent event = (ExecutionVertexResetEvent) jobEvent;
            for (ExecutionVertexID executionVertexId : event.getExecutionVertexIds()) {
                executionVertexFinishedEventMap.remove(executionVertexId);
            }
        } else if (jobEvent instanceof ExecutionJobVertexInitializedEvent) {
            jobVertexInitializedEvents.add((ExecutionJobVertexInitializedEvent) jobEvent);
        } else {
            throw new IllegalStateException("Unsupported job event " + jobEvent);
        }
    }

    @Override
    public void finalizeReplay() throws Exception {
        if (executionVertexFinishedEventMap.isEmpty()) {
            return;
        }

        LinkedList<ExecutionVertexFinishedEvent> finishedEvents =
                new LinkedList<>(executionVertexFinishedEventMap.values());

        // transition states of all vertices
        for (ExecutionVertexFinishedEvent event : finishedEvents) {
            JobVertexID jobVertexId = event.getExecutionVertexId().getJobVertexId();
            ExecutionJobVertex jobVertex = context.getExecutionGraph().getJobVertex(jobVertexId);
            checkState(jobVertex.isInitialized());

            int subTaskIndex = event.getExecutionVertexId().getSubtaskIndex();
            Execution execution =
                    jobVertex.getTaskVertices()[subTaskIndex].getCurrentExecutionAttempt();
            // recover execution info.
            execution.recoverExecution(
                    event.getExecutionAttemptId(),
                    event.getTaskManagerLocation(),
                    event.getUserAccumulators(),
                    event.getIOMetrics());
        }
    }

    @Override
    public void onExecutionVertexReset(Collection<ExecutionVertexID> vertices) {
        // write execute vertex reset event.
        checkState(!isRecovering());
        jobEventManager.writeEvent(new ExecutionVertexResetEvent(new ArrayList<>(vertices)), false);
    }

    @Override
    public void onExecutionFinished(ExecutionVertexID executionVertexId) {
        log.warn("On execution finished will be ignored in streaming mode.");
    }

    @Override
    public void onAllTasksRunningOrFinished() {
        if (!context.getExecutionGraph().getState().isTerminalState()) {
            jobEventManager.writeEmptyEvent(ALL_TASKS_RUNNING);
        } else {
            log.warn(
                    "On all tasks running or finished but job status is on {}",
                    context.getExecutionGraph().getState());
        }
    }

    @Override
    public void onJobRunIntoUnRecoverable() {
        jobEventManager.clearEmptyEvent(ALL_TASKS_RUNNING);
    }

    protected void recoverFailed() {
        String message =
                String.format(
                        "Job %s recover failed from JM failover, fail global.",
                        context.getExecutionGraph().getJobID());
        log.warn(message);
        context.getExecutionGraph().transitionState(JobStatus.RECONCILING, JobStatus.RUNNING);

        // clear job events and restart job event manager.
        jobEventManager.stop(true);
        try {
            jobEventManager.start();
        } catch (Throwable throwable) {
            context.failJob(
                    throwable,
                    System.currentTimeMillis(),
                    FailureEnricherUtils.EMPTY_FAILURE_LABELS);
            return;
        }

        context.onRecoveringFailed();
    }

    protected ExecutionVertex getExecutionVertex(final ExecutionVertexID executionVertexId) {
        return context.getExecutionGraph()
                .getAllVertices()
                .get(executionVertexId.getJobVertexId())
                .getTaskVertices()[executionVertexId.getSubtaskIndex()];
    }

    protected void checkExecutionGraphState() {
        for (ExecutionVertex executionVertex :
                context.getExecutionGraph().getAllExecutionVertices()) {
            ExecutionState state = executionVertex.getExecutionState();
            checkState(state == ExecutionState.CREATED || state == ExecutionState.FINISHED);
        }
    }

    protected ExecutionJobVertex getExecutionJobVertex(final JobVertexID jobVertexId) {
        return context.getExecutionGraph().getAllVertices().get(jobVertexId);
    }

    private void recoverFinished() {
        log.info(
                "Job {} successfully recovered from JM failover",
                context.getExecutionGraph().getJobID());

        context.getExecutionGraph().transitionState(JobStatus.RECONCILING, JobStatus.RUNNING);
        context.onRecoveringFinished(Collections.emptySet());
    }

    protected void resetVerticesInRecovering(
            Set<ExecutionVertexID> nextVertices, boolean baseOnResultPartitionConsumable)
            throws Exception {
        checkState(isRecovering());

        Set<ExecutionVertexID> verticesToRestart = new HashSet<>();
        while (!nextVertices.isEmpty()) {
            for (ExecutionVertexID executionVertexId : nextVertices) {
                if (!verticesToRestart.contains(executionVertexId)) {
                    verticesToRestart.addAll(
                            context.getTasksNeedingRestart(
                                    executionVertexId, baseOnResultPartitionConsumable));
                }
            }

            Set<JobVertexID> extraNeedToRestartJobVertices =
                    verticesToRestart.stream()
                            .map(ExecutionVertexID::getJobVertexId)
                            .filter(jobVerticesWithUnRecoveredCoordinators::contains)
                            .collect(Collectors.toSet());
            jobVerticesWithUnRecoveredCoordinators.removeAll(extraNeedToRestartJobVertices);

            nextVertices =
                    extraNeedToRestartJobVertices.stream()
                            .flatMap(
                                    jobVertexId -> {
                                        ExecutionJobVertex jobVertex =
                                                getExecutionJobVertex(jobVertexId);
                                        return Arrays.stream(jobVertex.getTaskVertices())
                                                .map(ExecutionVertex::getID);
                                    })
                            .collect(Collectors.toSet());
        }

        // we only reset tasks which are not CREATED.
        Set<ExecutionVertexID> verticesToReset =
                verticesToRestart.stream()
                        .filter(
                                executionVertexID ->
                                        getExecutionVertex(executionVertexID).getExecutionState()
                                                != ExecutionState.CREATED)
                        .collect(Collectors.toSet());

        context.resetVerticesInRecovering(verticesToReset);
    }

    private CompletableFuture<Void> recoverTasks() {
        context.getMainThreadExecutor().assertRunningInMainThread();

        CompletableFuture<
                        Tuple2<
                                DefaultJobRecoveryHandler.ReconcileResult,
                                Collection<TaskExecutionInfo>>>
                reconcileTasksFuture = reconcileTasks();

        // Handle tasks missing and recover the reported tasks
        return reconcileTasksFuture.thenAcceptAsync(
                tuple2 -> {
                    DefaultJobRecoveryHandler.ReconcileResult reconcileResult = tuple2.f0;
                    Collection<TaskExecutionInfo> fetchedTaskExecutionInfos = tuple2.f1;

                    log.info(
                            "Missed tasks: {}, tasks fetched: {}.",
                            reconcileResult.tasksMissing,
                            reconcileResult.tasksFetched);

                    Map<ResourceID, Set<ExecutionAttemptID>> tasksUnknown = new HashMap<>();
                    List<TaskExecutionInfo> tasksToRecover =
                            new ArrayList<>(fetchedTaskExecutionInfos);
                    // step0: check task state
                    for (TaskExecutionInfo taskExecutionInfo : fetchedTaskExecutionInfos) {
                        if (taskExecutionInfo.getExecutionState() == ExecutionState.DEPLOYING
                                || taskExecutionInfo.getExecutionState()
                                        == ExecutionState.INITIALIZING
                                || taskExecutionInfo.getExecutionState()
                                        == ExecutionState.CANCELING) {
                            updateRecoveredTasks(taskExecutionInfo, tasksUnknown, tasksToRecover);
                        }
                    }

                    List<TaskExecutionInfo> tasksToRecoverSlot = new ArrayList<>(tasksToRecover);

                    // step1: recover the slots for executions, the corresponding logical slot will
                    // be set as null if slot recovering unexpected
                    Map<ExecutionVertexID, LogicalSlot> evToLogicalSlot =
                            context.getShuffleMaster()
                                    .recoverSlots(
                                            context.getExecutionGraph().getJobID(),
                                            tasksToRecoverSlot);

                    for (TaskExecutionInfo taskExecutionInfo : tasksToRecoverSlot) {
                        ExecutionAttemptID executionAttemptID =
                                taskExecutionInfo.getExecutionAttemptID();
                        ExecutionJobVertex ejv =
                                context.getExecutionGraph()
                                        .getJobVertex(executionAttemptID.getJobVertexId());
                        ExecutionVertex ev =
                                ejv.getTaskVertices()[executionAttemptID.getSubtaskIndex()];
                        LogicalSlot logicalSlot = evToLogicalSlot.get(ev.getID());
                        if (logicalSlot == null) {
                            log.warn(
                                    "Recover logical slot for execution vertex {} failed, add to resetting list",
                                    ev.getID());
                            updateRecoveredTasks(taskExecutionInfo, tasksUnknown, tasksToRecover);
                            continue;
                        }
                        try {
                            // fill the payload
                            if (!ev.reconcileExecution(
                                    taskExecutionInfo.getExecutionState(),
                                    taskExecutionInfo.getCreateTimestamp(),
                                    logicalSlot,
                                    taskExecutionInfo.getAccumulatorSnapshot(),
                                    taskExecutionInfo.getIoMetricsSnapshot())) {
                                updateRecoveredTasks(
                                        taskExecutionInfo, tasksUnknown, tasksToRecover);
                                log.info(
                                        "Failed to reconcile status for execution {} with state {}",
                                        taskExecutionInfo.getExecutionAttemptID(),
                                        taskExecutionInfo.getExecutionState());
                            }
                        } catch (Exception e) {
                            log.warn(
                                    "Fail to recover vertex execution {}",
                                    taskExecutionInfo.getExecutionAttemptID(),
                                    e);
                            updateRecoveredTasks(taskExecutionInfo, tasksUnknown, tasksToRecover);
                        }
                    }

                    // step2: recover the latest splits assignment status
                    // Filter out all un-finished executions and recover OperatorCoordinator if it's
                    // recoverable
                    Set<JobVertexID> jobVerticesWithUnRecoverableCoordinators = new HashSet<>();
                    Set<ExecutionJobVertex> jobVerticesCanBeRecovered = new HashSet<>();
                    context.getExecutionGraph()
                            .getAllExecutionVertices()
                            .forEach(
                                    executionVertex -> {
                                        if (executionVertex.getExecutionState()
                                                != ExecutionState.FINISHED) {
                                            ExecutionJobVertex jobVertex =
                                                    executionVertex.getJobVertex();
                                            if (!jobVerticesWithUnRecoverableCoordinators.contains(
                                                            jobVertex.getJobVertexId())
                                                    && !jobVerticesCanBeRecovered.contains(
                                                            jobVertex)) {
                                                log.info(
                                                        "Check if all coordinators can be recovered");
                                                if (allCoordinatorCanBeRecovered(jobVertex)) {
                                                    jobVerticesCanBeRecovered.add(jobVertex);
                                                } else {
                                                    log.warn(
                                                            "Unrecoverable job vertex {} with un-recoverable coordinator, restart tasks of this vertex later.",
                                                            jobVertex.getJobVertexId());
                                                    jobVerticesWithUnRecoverableCoordinators.add(
                                                            jobVertex.getJobVertexId());
                                                }
                                            }
                                        }
                                    });

                    // remove tasks with un-recoverable coordinator from toRecover list
                    tasksToRecover.stream()
                            .filter(
                                    task ->
                                            jobVerticesWithUnRecoverableCoordinators.contains(
                                                    task.getExecutionAttemptID()
                                                            .getExecutionVertexId()
                                                            .getJobVertexId()))
                            .collect(Collectors.toList())
                            .forEach(
                                    task ->
                                            updateRecoveredTasks(
                                                    task, tasksUnknown, tasksToRecover));

                    // to recover enumerator list
                    List<TaskExecutionInfo> tasksToRecoverCoordinators =
                            new ArrayList<>(tasksToRecover);

                    // recover job vertices that can be recovered
                    jobVerticesCanBeRecovered.forEach(
                            jobVertex -> {
                                JobVertexID jobVertexID = jobVertex.getJobVertexId();
                                List<TaskExecutionInfo> tasksToRecoverEnumerator =
                                        tasksToRecoverCoordinators.stream()
                                                .filter(
                                                        task ->
                                                                task.getExecutionAttemptID()
                                                                        .getExecutionVertexId()
                                                                        .getJobVertexId()
                                                                        .equals(jobVertexID))
                                                .collect(Collectors.toList());
                                for (OperatorCoordinatorHolder holder :
                                        jobVertex.getOperatorCoordinators()) {
                                    RecoverableFromMasterFailover coordinator =
                                            (RecoverableFromMasterFailover) holder.coordinator();
                                    if (!tasksToRecoverEnumerator.isEmpty()
                                            && !coordinator.recoverFromTaskExecutionInfo(
                                                    null,
                                                    tasksToRecoverEnumerator,
                                                    holder.operatorId())) {
                                        // recover enumerator failed, add it to tasksUnknown
                                        tasksToRecoverEnumerator.forEach(
                                                task ->
                                                        updateRecoveredTasks(
                                                                task,
                                                                tasksUnknown,
                                                                tasksToRecover));
                                    }
                                }
                            });

                    // step3: recover scheduled regions
                    context.recoverScheduledRegions(
                            Sets.union(reconcileResult.tasksFetched, reconcileResult.tasksMissing));

                    // all tasks running or finished
                    if (reconcileResult.tasksMissing.isEmpty()
                            && tasksUnknown.isEmpty()
                            && context.isAllTasksRunningOrFinished()) {
                        log.info("All tasks running or finished in master failure recovery.");
                        context.onAllTasksRunningOrFinished();
                    }

                    // step4: handle missed and unknown executions
                    if (!reconcileResult.tasksMissing.isEmpty()) {
                        log.info("Start to handle missing tasks {}", reconcileResult.tasksMissing);
                        context.onTasksMissing(reconcileResult.tasksMissing);
                    }
                    if (!tasksUnknown.isEmpty()) {
                        log.info("Start to handle unknown tasks {}", tasksUnknown);
                        context.onTasksUnknown(
                                context.getExecutionGraph().getJobID(), tasksUnknown);
                    }
                },
                context.getMainThreadExecutor());
    }

    private boolean allCoordinatorCanBeRecovered(ExecutionJobVertex jobVertex) {
        return jobVertex.getOperatorCoordinators().stream()
                .allMatch(
                        holder -> {
                            log.info("holder coordinator is {}", holder.coordinator());
                            return holder.coordinator() instanceof RecoverableFromMasterFailover;
                        });
    }

    private void updateRecoveredTasks(
            TaskExecutionInfo taskExecutionInfo,
            Map<ResourceID, Set<ExecutionAttemptID>> tasksUnknown,
            List<TaskExecutionInfo> tasksToRecover) {
        tasksUnknown
                .computeIfAbsent(
                        taskExecutionInfo.getTaskManagerResourceID(), ignored -> new HashSet<>())
                .add(taskExecutionInfo.getExecutionAttemptID());
        tasksToRecover.remove(taskExecutionInfo);
        log.info(
                "Task {} is unknown and need to be restart later.",
                taskExecutionInfo.getExecutionAttemptID());
    }

    private CompletableFuture<
                    Tuple2<
                            DefaultJobRecoveryHandler.ReconcileResult,
                            Collection<TaskExecutionInfo>>>
            reconcileTasks() {
        Set<ExecutionVertexID> tasksToFetch = new HashSet<>();
        // Filter out all un-finished executions
        context.getExecutionGraph()
                .getAllExecutionVertices()
                .forEach(
                        executionVertex -> {
                            if (executionVertex.getExecutionState() != ExecutionState.FINISHED) {
                                ExecutionVertexID executionVertexID = executionVertex.getID();
                                log.debug(
                                        "Need to fetch task {} with attemptID {}",
                                        executionVertex.getTaskNameWithSubtaskIndex(),
                                        executionVertexID);
                                tasksToFetch.add(executionVertexID);
                            }
                        });

        // finish task fetching or time it out with partial taskExecutionInfo
        CompletableFuture<Collection<TaskExecutionInfo>> fetchTasksFuture =
                context.getShuffleMaster()
                        .getTasksInfo(
                                context.getExecutionGraph().getJobID(),
                                previousWorkerRecoveryTimeout,
                                tasksToFetch);

        // To classify tasks missing and waiting to recover
        return fetchTasksFuture.thenApplyAsync(
                taskExecutionInfos -> {
                    Set<ExecutionVertexID> actualFetchedTasks =
                            taskExecutionInfos.stream()
                                    .map(
                                            taskExecutionInfo ->
                                                    taskExecutionInfo
                                                            .getExecutionAttemptID()
                                                            .getExecutionVertexId())
                                    .collect(Collectors.toSet());

                    Set<ExecutionVertexID> actualTasksMissing =
                            Sets.difference(tasksToFetch, actualFetchedTasks);

                    return Tuple2.of(
                            new DefaultJobRecoveryHandler.ReconcileResult(
                                    actualTasksMissing, actualFetchedTasks),
                            taskExecutionInfos);
                },
                context.getMainThreadExecutor());
    }

    private static class ReconcileResult {
        private final Set<ExecutionVertexID> tasksMissing;
        private final Set<ExecutionVertexID> tasksFetched;

        ReconcileResult(Set<ExecutionVertexID> tasksMissing, Set<ExecutionVertexID> tasksFetched) {
            this.tasksMissing = checkNotNull(tasksMissing);
            this.tasksFetched = checkNotNull(tasksFetched);
        }
    }
}
