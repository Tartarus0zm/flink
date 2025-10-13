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

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.runtime.checkpoint.RestoredCheckpointStats;
import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.metrics.MetricNames;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/** The JobUpdateMetricsManager is responsible for job update request metrics. */
public class JobUpdateMetricsManager {

    private static final Logger log = LoggerFactory.getLogger(JobUpdateMetricsManager.class);
    private final Map<JobUpdateStage, Long> stageStartTimestampMapper;
    private final Map<JobUpdateStage, Long> stageEndTimestampMapper;
    private final Map<JobUpdateStage, Long> stageDurationMapper;
    private final Counter numCompletedJobUpdatesCounter = new SimpleCounter();
    private final Counter numTotalJobUpdatesCounter = new SimpleCounter();
    private final Counter numFailedJobUpdatesCounter = new SimpleCounter();
    private final Counter numTotalJobRescaleUpdatesCounter = new SimpleCounter();
    private final Counter numTotalJobConfigUpdatesCounter = new SimpleCounter();
    private final Counter numTotalJobReplacUpdatesCounter = new SimpleCounter();
    private final BiConsumer<Integer, Long> downtimeDurationUpdatedListener;
    @Nullable private JobUpdateStage currentJobUpdateStage;
    // The job update e2e time consumption, from the old job start hot-update to the running of all
    // tasks of new job.
    private long jobUpdateEndToEndTimeMs;
    // The job update finish time consumption, from the old job start hot-update to when new jobs
    // start to be scheduled.
    private long jobUpdateActionTimeMs;
    private long jobUpdateDownTimeMs;
    private int requestId;
    /**
     * This field represents the start timestamp of the update request corresponding to the
     * requestId.
     */
    private long updateStartTimestamp;
    /**
     * This field represents the start timestamp of the update request corresponding to the
     * requestIdWaitingForAllTasksRunning.
     */
    private long updateStartTimestampWaitingForAllTasksRunning;
    /**
     * This field is used for computing job update downtime. The value is taken from the start
     * timestamp of suspend old scheduler of the update request corresponding to the requestId.
     */
    private long downtimeStartTimestamp;
    /**
     * This field is used for computing job update downtime. The value is taken from the start
     * timestamp of suspend old scheduler of the update request corresponding to the
     * requestIdWaitingForAllTasksRunning.
     */
    private long downtimeStartTimestampWaitingForAllTasksRunning;
    /**
     * The optional stats of restored checkpoint that will be used for restarting the job, which was
     * triggered by the hot-update process.
     */
    private @Nullable RestoredCheckpointStats restoredCheckpointStats;
    /**
     * This field is used when all tasks running and avoid the request id is modified by the next
     * update.
     */
    private int requestIdWaitingForAllTasksRunning;

    private boolean waitingForAllTasksRunning;

    public JobUpdateMetricsManager(BiConsumer<Integer, Long> downtimeDurationUpdatedListener) {
        stageStartTimestampMapper = new HashMap<>();
        stageEndTimestampMapper = new HashMap<>();
        stageDurationMapper = new HashMap<>();
        this.downtimeDurationUpdatedListener = checkNotNull(downtimeDurationUpdatedListener);
    }

    public void start(
            int id,
            boolean triggerJobRescale,
            boolean triggerJobConfigUpdate,
            boolean triggerJobReplace)
            throws Exception {
        this.requestId = id;
        // update counter metrics
        numTotalJobUpdatesCounter.inc();
        if (triggerJobRescale || triggerJobConfigUpdate || triggerJobReplace) {
            if (triggerJobRescale) {
                numTotalJobRescaleUpdatesCounter.inc();
            }
            if (triggerJobConfigUpdate) {
                numTotalJobConfigUpdatesCounter.inc();
            }
            if (triggerJobReplace) {
                numTotalJobReplacUpdatesCounter.inc();
            }
        } else {
            throw new IllegalArgumentException();
        }
        resetMetrics();
        updateStartTimestamp = System.currentTimeMillis();
    }

    private void resetMetrics() {
        // Clear the stage timestamp map and time consumption metrics.
        stageStartTimestampMapper.clear();
        stageEndTimestampMapper.clear();
        stageDurationMapper.clear();
        jobUpdateEndToEndTimeMs = 0L;
        jobUpdateActionTimeMs = 0L;
        jobUpdateDownTimeMs = 0L;
        downtimeStartTimestamp = 0L;
    }

    public void finish(
            boolean waitingForAllTasksRunning,
            @Nullable RestoredCheckpointStats restoredCheckpointStats) {
        endCurrentStageInternal();
        numCompletedJobUpdatesCounter.inc();
        this.waitingForAllTasksRunning = waitingForAllTasksRunning;
        refreshTimeConsumption();
        if (waitingForAllTasksRunning) {
            requestIdWaitingForAllTasksRunning = requestId;
            updateStartTimestampWaitingForAllTasksRunning = updateStartTimestamp;
            downtimeStartTimestampWaitingForAllTasksRunning = downtimeStartTimestamp;
            this.restoredCheckpointStats = restoredCheckpointStats;
        } else {
            long currentTimeMillis = System.currentTimeMillis();
            jobUpdateEndToEndTimeMs = currentTimeMillis - updateStartTimestamp;
            jobUpdateDownTimeMs =
                    downtimeStartTimestamp == 0L ? 0L : currentTimeMillis - downtimeStartTimestamp;
            downtimeDurationUpdatedListener.accept(requestId, jobUpdateDownTimeMs);
        }
    }

    public void markDowntimeStarted() {
        downtimeStartTimestamp = System.currentTimeMillis();
    }

    private void refreshTimeConsumption() {
        List<String> stageTimeConsumptionMsg = new ArrayList<>();
        jobUpdateActionTimeMs = System.currentTimeMillis() - updateStartTimestamp;

        for (JobUpdateStage stage : JobUpdateStage.values()) {
            if (stageEndTimestampMapper.containsKey(stage)) {
                stageTimeConsumptionMsg.add(
                        String.format("Stage %s: %s ms", stage, refreshStageDuration(stage)));
            }
        }

        String msg =
                stageTimeConsumptionMsg.isEmpty()
                        ? "."
                        : ", time consumption of each stage is: "
                                + "{"
                                + String.join(", ", stageTimeConsumptionMsg)
                                + ".}";
        log.info(
                "The job update {} is completed successfully in {} ms" + msg,
                requestId,
                jobUpdateActionTimeMs);
    }

    public void logLastCanceledOrFailedExecution(
            @Nullable Execution lastExecutionOnCancelledOrFailed) {
        if (lastExecutionOnCancelledOrFailed == null) {
            log.warn(
                    "Unable to log details: No record of the last canceled or failed execution found.");
            return;
        }

        log.info(
                "The last execution attempt that was either cancelled or failed in update {} process is: {}, with ID: {}, assigned at location: {}. Duration: {} ms.",
                requestId,
                lastExecutionOnCancelledOrFailed.getVertex().getTaskName(),
                lastExecutionOnCancelledOrFailed.getAttemptId(),
                lastExecutionOnCancelledOrFailed.getAssignedResourceLocation(),
                System.currentTimeMillis()
                        - stageStartTimestampMapper.get(JobUpdateStage.SUSPENDING_OLD_SCHEDULER));
    }

    private long refreshStageDuration(JobUpdateStage stage) {
        long duration = stageEndTimestampMapper.get(stage) - stageStartTimestampMapper.get(stage);
        stageDurationMapper.put(stage, duration);
        return duration;
    }

    public void fail() {
        waitingForAllTasksRunning = false;
        restoredCheckpointStats = null;
        currentJobUpdateStage = null;
        numFailedJobUpdatesCounter.inc();
    }

    /* Register metrics when new JobMetricGroup created.*/
    public void registerMetrics(MetricGroup metricGroup) {
        metricGroup.gauge(
                MetricNames.TAKE_SNAPSHOT_TIME,
                () -> getStageDuration(JobUpdateStage.TAKING_SNAPSHOT));
        metricGroup.gauge(
                MetricNames.CREATE_NEW_SCHEDULER_TIME,
                () -> getStageDuration(JobUpdateStage.CREATING_NEW_SCHEDULER));
        metricGroup.gauge(
                MetricNames.PREALLOCATE_RESOURCE_TIME,
                () -> getStageDuration(JobUpdateStage.PRE_ALLOCATING_RESOURCE));
        metricGroup.gauge(
                MetricNames.SUSPEND_OLD_SCHEDULER_TIME,
                () -> getStageDuration(JobUpdateStage.SUSPENDING_OLD_SCHEDULER));
        metricGroup.gauge(MetricNames.JOB_UPDATE_END_TO_END_TIME, () -> jobUpdateEndToEndTimeMs);
        metricGroup.gauge(MetricNames.JOB_UPDATE_ACTION_TIME, () -> jobUpdateActionTimeMs);
        metricGroup.gauge(MetricNames.JOB_UPDATE_DOWN_TIME, () -> jobUpdateDownTimeMs);
        metricGroup.counter(MetricNames.NUM_TOTAL_JOB_UPDATES, numTotalJobUpdatesCounter);
        metricGroup.counter(
                MetricNames.NUM_TOTAL_JOB_RESCALE_UPDATES, numTotalJobRescaleUpdatesCounter);
        metricGroup.counter(MetricNames.NUM_COMPLETED_JOB_UPDATES, numCompletedJobUpdatesCounter);
        metricGroup.counter(
                MetricNames.NUM_TOTAL_JOB_CONFIG_UPDATE_UPDATES, numTotalJobConfigUpdatesCounter);
        metricGroup.counter(
                MetricNames.NUM_TOTAL_JOB_REPLACE_UPDATE_UPDATES, numTotalJobReplacUpdatesCounter);
        metricGroup.counter(MetricNames.NUM_FAILED_JOB_UPDATES, numFailedJobUpdatesCounter);
    }

    /**
     * Update the current stage complete timestamp and switch stage to target stage.
     *
     * @param targetStage the target JobUpdateStage.
     */
    public void startNewStage(JobUpdateStage targetStage) {
        endCurrentStageInternal();
        startStageInternal(targetStage);
    }

    private void startStageInternal(JobUpdateStage targetStage) {
        checkState(currentJobUpdateStage == null);
        currentJobUpdateStage = targetStage;
        stageStartTimestampMapper.put(currentJobUpdateStage, System.currentTimeMillis());
    }

    private void endCurrentStageInternal() {
        if (currentJobUpdateStage != null) {
            stageEndTimestampMapper.put(currentJobUpdateStage, System.currentTimeMillis());
            currentJobUpdateStage = null;
        }
    }

    public void notifyAllTasksRunning() {
        if (!waitingForAllTasksRunning) {
            return;
        } else {
            waitingForAllTasksRunning = false;
        }
        long currentTimeMillis = System.currentTimeMillis();

        if (restoredCheckpointStats != null) {
            log.info(
                    "The new job is running again successfully after job update {}, restored from checkpoint {} with size {} bytes, the update end to end time is {} ms and the downtime is {} ms.",
                    requestIdWaitingForAllTasksRunning,
                    restoredCheckpointStats.getCheckpointId(),
                    restoredCheckpointStats.getStateSize(),
                    currentTimeMillis - updateStartTimestampWaitingForAllTasksRunning,
                    currentTimeMillis - downtimeStartTimestampWaitingForAllTasksRunning);

            restoredCheckpointStats = null;
        } else {
            log.info(
                    "The new job is running again successfully after job update {}, without restoration from a checkpoint, the update end to end time is {} ms and the downtime is {} ms.",
                    requestIdWaitingForAllTasksRunning,
                    currentTimeMillis - updateStartTimestampWaitingForAllTasksRunning,
                    currentTimeMillis - downtimeStartTimestampWaitingForAllTasksRunning);
        }

        // Because the job update with restart can accept new update requests while waiting for
        // all task running for new jobs, we only update the jobUpdateEndToEndTimeMs and
        // jobUpdateDownTimeMs metrics when the current requestId is equal to the requestId
        // waiting for all task runs.
        if (requestIdWaitingForAllTasksRunning == requestId) {
            jobUpdateEndToEndTimeMs =
                    currentTimeMillis - updateStartTimestampWaitingForAllTasksRunning;
            jobUpdateDownTimeMs =
                    currentTimeMillis - downtimeStartTimestampWaitingForAllTasksRunning;
            downtimeDurationUpdatedListener.accept(
                    requestIdWaitingForAllTasksRunning, jobUpdateDownTimeMs);
        }
    }

    private long getStageDuration(JobUpdateStage stage) {
        return stageDurationMapper.getOrDefault(stage, 0L);
    }
}
