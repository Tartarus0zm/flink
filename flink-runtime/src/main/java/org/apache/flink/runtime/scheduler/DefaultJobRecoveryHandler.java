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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.failure.FailureEnricherUtils;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmaster.event.ExecutionJobVertexInitializedEvent;
import org.apache.flink.runtime.jobmaster.event.ExecutionVertexFinishedEvent;
import org.apache.flink.runtime.jobmaster.event.ExecutionVertexResetEvent;
import org.apache.flink.runtime.jobmaster.event.JobEvent;
import org.apache.flink.runtime.jobmaster.event.JobEventManager;
import org.apache.flink.runtime.jobmaster.event.JobEventReplayHandler;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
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

    @VisibleForTesting public static final String JOB_SCHEDULED_TO_RUNNING = "job_is_running";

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

        if (!jobEventManager.replay(this)) {
            log.warn(
                    "Fail to replay log for {}, will start the job as a new one.",
                    context.getExecutionGraph().getJobID());
            recoverFailed();
            return;
        }
        // todo: communicate with TM, will be done in following pr
        log.info("Replay all job events successfully.");
        recoverFinished();
    }

    @Override
    public boolean needRecover() {
        return jobEventManager.hasEmptyEvent(JOB_SCHEDULED_TO_RUNNING);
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
        checkState(!isRecovering());

        Execution execution = getExecutionVertex(executionVertexId).getCurrentExecutionAttempt();

        // check whether the job vertex is finished.
        ExecutionJobVertex jobVertex = execution.getVertex().getJobVertex();
        boolean jobVertexFinished = jobVertex.getAggregateState() == ExecutionState.FINISHED;

        // write job event.
        jobEventManager.writeEvent(
                new ExecutionVertexFinishedEvent(
                        execution.getAttemptId(),
                        execution.getAssignedResourceLocation(),
                        Collections.emptyMap(),
                        null,
                        execution.getIOMetrics(),
                        execution.getUserAccumulators()),
                jobVertexFinished);
    }

    @Override
    public void onAllTasksRunningOrFinished() {
        checkState(!context.getExecutionGraph().getState().isTerminalState());

        jobEventManager.writeEmptyEvent(JOB_SCHEDULED_TO_RUNNING);
    }

    @Override
    public void onJobGloballyTerminated() {
        jobEventManager.clearEmptyEvent(JOB_SCHEDULED_TO_RUNNING);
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
        checkExecutionGraphState();
        context.onRecoveringFinished(null);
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
}
