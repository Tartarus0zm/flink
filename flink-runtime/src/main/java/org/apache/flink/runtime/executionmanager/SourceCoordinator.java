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

package org.apache.flink.runtime.executionmanager;

import org.apache.flink.api.common.KafkaConfig;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.jobmaster.FlinkKafkaTwoClustersConsumerInfo;
import org.apache.flink.runtime.rest.handler.hotupdate.HotUpdateType;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.flink.util.Preconditions.checkArgument;

/** Coordinate kafka sources. */
public class SourceCoordinator {
    private static final Logger LOG = LoggerFactory.getLogger(SourceCoordinator.class);

    private static final long DEFAULT_MAX_PROGRESS_DIFF = 5 * 60 * 1000;

    // TODO: coordinate sources by subGraph.
    private static final int DEFAULT_SUB_GRAPH_ID = -1;

    private final long sourceAlignInterval;

    private volatile double progressRate;
    private volatile long maxProgressDiff;

    private volatile long processStart = Long.MIN_VALUE;
    private long eventStart = Long.MIN_VALUE;

    private long lastStrategyTime = Long.MIN_VALUE;

    private ConcurrentHashMap<Integer, ConcurrentHashMap<ExecutionAttemptID, SourceStatus>>
            subGraphStatusMap;
    private ConcurrentHashMap<Integer, SourceAlignInfo> subGraphAlignInfoMap;

    private final FlinkKafkaTwoClustersConsumerInfo flinkKafkaTwoClustersConsumerInfo;
    private int totalFailDeserializedRecordNum;
    private final long failDeserializedInterval;
    private long failDeserializedIntervalStart;

    public SourceCoordinator(KafkaConfig kafkaConfig) {
        this.sourceAlignInterval = kafkaConfig.getSourceAlignInterval();
        this.progressRate = kafkaConfig.getProgressRate();
        this.maxProgressDiff = generateMaxProgressDiff(kafkaConfig);
        this.flinkKafkaTwoClustersConsumerInfo = new FlinkKafkaTwoClustersConsumerInfo();
        this.failDeserializedInterval = kafkaConfig.getFailDeserializedInterval();
        reset();
    }

    public void reset() {
        LOG.info("Reset subGraphStatusMap and subGraphAlignInfoMap");
        this.subGraphStatusMap = new ConcurrentHashMap<>();
        subGraphStatusMap.put(DEFAULT_SUB_GRAPH_ID, new ConcurrentHashMap<>());
        this.subGraphAlignInfoMap = new ConcurrentHashMap<>();
        subGraphAlignInfoMap.put(
                DEFAULT_SUB_GRAPH_ID, new SourceAlignInfo(Long.MIN_VALUE, Long.MAX_VALUE));
    }

    private long generateMaxProgressDiff(KafkaConfig kafkaConfig) {
        long maxSourceWatermarkDiff = kafkaConfig.getMaxSourceWatermarkDiff();
        long maxKafkaTimestampDiff = kafkaConfig.getMaxKafkaTimestampDiff();
        long maxProgressDiff =
                maxSourceWatermarkDiff != Long.MAX_VALUE
                        ? maxSourceWatermarkDiff
                        : maxKafkaTimestampDiff;

        if (kafkaConfig.getProgressRate() > 0 && maxProgressDiff == Long.MAX_VALUE) {
            maxProgressDiff = DEFAULT_MAX_PROGRESS_DIFF;
        }

        LOG.info(
                "maxSourceWatermarkDiff is {}, maxKafkaTimestampDiff is {}, maxProgressDiff is {}, progressRate is {}, "
                        + "sourceAlignInterval is {}",
                maxSourceWatermarkDiff,
                maxKafkaTimestampDiff,
                maxProgressDiff,
                progressRate,
                sourceAlignInterval);
        return maxProgressDiff;
    }

    public void updateDynamicConf(HotUpdateType hotUpdateType, String value) {
        switch (hotUpdateType) {
            case MAX_SOURCE_WATERMARK_DIFF:
            case MAX_KAFKA_TIMESTAMP_DIFF:
                maxProgressDiff = Long.parseLong(value);
                if (maxProgressDiff == 0L) {
                    maxProgressDiff = Long.MAX_VALUE;
                }
                checkArgument(maxProgressDiff > 0);
                break;
            case SOURCE_PROGRESS_RATE:
                progressRate = Double.parseDouble(value);
                checkArgument(progressRate >= 1);
                maxProgressDiff =
                        (maxProgressDiff != Long.MAX_VALUE
                                ? maxProgressDiff
                                : DEFAULT_MAX_PROGRESS_DIFF);
                processStart = Long.MIN_VALUE;
                break;
            default:
        }
        LOG.info(
                "Dynamic config maxProgressDiff is {}, progressRate is {}",
                maxProgressDiff,
                progressRate);
    }

    public SourceAlignInfo updateSourceStatus(SourceStatus sourceStatus) {
        Map<ExecutionAttemptID, SourceStatus> subGraphStatus =
                subGraphStatusMap.get(DEFAULT_SUB_GRAPH_ID);
        subGraphStatus.put(sourceStatus.getExecutionAttemptID(), sourceStatus);

        long currentTime = System.currentTimeMillis();

        if (lastStrategyTime == Long.MIN_VALUE) {
            lastStrategyTime = currentTime;
        } else if (currentTime - sourceAlignInterval >= lastStrategyTime) {
            lastStrategyTime = currentTime;
            doStrategy(currentTime);
        }

        return subGraphAlignInfoMap.get(DEFAULT_SUB_GRAPH_ID);
    }

    private void doStrategy(long currentTime) {
        Map<ExecutionAttemptID, SourceStatus> sourceStatusMap =
                subGraphStatusMap.get(DEFAULT_SUB_GRAPH_ID);

        long targetTime = currentTime + sourceAlignInterval;

        int timeoutNum = 0;
        int limitedNum = 0;

        boolean inited = false;

        SourceStatus slowestSource = null;
        SourceStatus fastestSource = null;
        SourceStatus predictSlowestSource = null;

        for (SourceStatus sourceStatus : sourceStatusMap.values()) {
            if (sourceStatus.getProgress() == Long.MIN_VALUE) {
                LOG.debug("Invalidate {}", sourceStatus);
            } else if (currentTime - sourceStatus.getGenerateTime() > sourceAlignInterval) {
                ++timeoutNum;
            } else {
                limitedNum += sourceStatus.isLimited() ? 1 : 0;
                if (!inited) {
                    inited = true;
                    fastestSource = sourceStatus;
                    slowestSource = sourceStatus;
                    predictSlowestSource = sourceStatus;
                } else if (sourceStatus.getProgress() < slowestSource.getProgress()) {
                    slowestSource = sourceStatus;
                } else if (sourceStatus.getProgress() > fastestSource.getProgress()) {
                    fastestSource = sourceStatus;
                } else if (sourceStatus.predictProgress(targetTime)
                        < predictSlowestSource.predictProgress(targetTime)) {
                    predictSlowestSource = sourceStatus;
                }
            }
        }

        if (!inited) {
            LOG.warn("No valid source status, timeoutNum is {}", timeoutNum);
            return;
        }

        if (isResetStartParam(currentTime, fastestSource, slowestSource)) {
            processStart = currentTime;
            eventStart = (fastestSource.getProgress() + slowestSource.getProgress()) / 2;
        }

        long targetProgressByRate = getTargetProgressByRate(targetTime);
        SourceAlignInfo sourceAlignInfo =
                new SourceAlignInfo(currentTime, targetTime, targetProgressByRate);

        boolean alignByRate = true;
        long targetProgressByDiff = Long.MAX_VALUE;
        if (shouldAlignByDiff(fastestSource, slowestSource)) {
            targetProgressByDiff = getTargetProgressByDiff(predictSlowestSource, targetTime);
            if (targetProgressByDiff < targetProgressByRate) {
                alignByRate = false;
                sourceAlignInfo.setTargetProgress(targetProgressByDiff);
            }
        }
        subGraphAlignInfoMap.put(DEFAULT_SUB_GRAPH_ID, sourceAlignInfo);
        if (sourceAlignInfo.getTargetProgress() != Long.MAX_VALUE || limitedNum > 0) {
            String alignInfo = alignByRate ? "rate" : "diff";
            LOG.info(
                    "Do align by {}. slowest is {}, fastest is {}, progressDiff is {}s. "
                            + "targetProgressByRate is {}, targetProgressByDiff is {}, sourceAlignInfo is {}, "
                            + "timeoutNum is {}, limitedNum is {}.",
                    alignInfo,
                    slowestSource,
                    fastestSource,
                    (fastestSource.getProgress() - slowestSource.getProgress()) / 1000,
                    targetProgressByRate,
                    targetProgressByDiff,
                    sourceAlignInfo,
                    timeoutNum,
                    limitedNum);
        }
    }

    private boolean isResetStartParam(
            long currentTime, SourceStatus fastestSource, SourceStatus slowestSource) {
        // If not inited or all sources are aligned but behind current targetProgressByRate.
        long currentTargetProgressByRate = getTargetProgressByRate(currentTime);
        boolean isReset =
                (processStart == Long.MIN_VALUE
                        || (!fastestSource.isLimited()
                                && fastestSource.getProgress()
                                        <= currentTargetProgressByRate - sourceAlignInterval));
        if (isReset) {
            LOG.info(
                    "Reset start param, currentTargetProgressByRate is {}, fastest is {}, slowest is {}",
                    currentTargetProgressByRate,
                    fastestSource,
                    slowestSource);
        }
        return isReset;
    }

    private boolean shouldAlignByDiff(SourceStatus fastestSource, SourceStatus slowestSource) {
        return (!slowestSource.isLimited()
                && maxProgressDiff != Long.MAX_VALUE
                && fastestSource.getProgress() - slowestSource.getProgress() >= maxProgressDiff);
    }

    private long getTargetProgressByDiff(SourceStatus predictSlowestSource, long targetTime) {
        SourceAlignInfo lastSourceAlignInfo = subGraphAlignInfoMap.get(DEFAULT_SUB_GRAPH_ID);
        long targetProgress = lastSourceAlignInfo.getTargetProgress();

        long predictedTargetWatermark =
                predictSlowestSource.predictProgress(targetTime) + maxProgressDiff / 2;
        if (targetProgress == Long.MAX_VALUE || predictedTargetWatermark > targetProgress) {
            targetProgress = predictedTargetWatermark;
        }

        return targetProgress;
    }

    private long getTargetProgressByRate(long targetTime) {
        long targetProgressByRate;
        if (progressRate <= 0) {
            targetProgressByRate = Long.MAX_VALUE;
        } else {
            targetProgressByRate =
                    (long)
                            (eventStart
                                    + (sourceAlignInterval + targetTime - processStart)
                                            * progressRate);
        }
        return targetProgressByRate;
    }

    public FlinkKafkaTwoClustersConsumerInfo getFlinkKafkaTwoClustersConsumerInfo() {
        return flinkKafkaTwoClustersConsumerInfo;
    }

    public int reportFailDeserializedRecord() {
        long currentTimestamp = System.currentTimeMillis();
        if (failDeserializedInterval <= 0
                || currentTimestamp - failDeserializedIntervalStart <= failDeserializedInterval) {
            return ++totalFailDeserializedRecordNum;
        } else {
            failDeserializedIntervalStart = currentTimestamp;
            totalFailDeserializedRecordNum = 1;
            return totalFailDeserializedRecordNum;
        }
    }
}
