package org.apache.flink.runtime.executionmanager;

import org.apache.flink.api.common.KafkaConfig;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Coordinate kafka sources.
 */
public class SourceCoordinator {
	private static final Logger LOG = LoggerFactory.getLogger(SourceCoordinator.class);

	// TODO: coordinate sources by subGraph.
	private static final int DEFAULT_SUB_GRAPH_ID = -1;

	private final long sourceAlignInterval;
	private final long maxProgressDiff;
	private final long maxWatermarkDiff;
	private final long maxKafkaTimestampDiff;
	private final double progressRate;

	private long lastStrategyTime = System.currentTimeMillis();

	private ConcurrentHashMap<Integer, ConcurrentHashMap<ExecutionAttemptID, SourceStatus>> subGraphStatusMap;
	private ConcurrentHashMap<Integer, SourceAlignInfo> subGraphAlignInfoMap;

	public SourceCoordinator(KafkaConfig kafkaConfig) {
		this.maxWatermarkDiff = kafkaConfig.getMaxSourceWatermarkDiff();
		this.maxKafkaTimestampDiff = kafkaConfig.getMaxKafkaTimestampDiff();
		this.maxProgressDiff = maxWatermarkDiff != Long.MAX_VALUE ? maxWatermarkDiff : maxKafkaTimestampDiff;
		this.progressRate = kafkaConfig.getProgressRate();
		this.sourceAlignInterval = kafkaConfig.getSourceAlignInterval();
		LOG.info("maxWatermarkDiff is {}, maxKafkaTimestampDiff is {}, maxProgressDiff is {}, progressRate is {}",
			maxWatermarkDiff, maxKafkaTimestampDiff, maxProgressDiff, progressRate);

		subGraphStatusMap = new ConcurrentHashMap<>();
		subGraphStatusMap.put(DEFAULT_SUB_GRAPH_ID, new ConcurrentHashMap<>());
		subGraphAlignInfoMap = new ConcurrentHashMap<>();
		subGraphAlignInfoMap.put(DEFAULT_SUB_GRAPH_ID, new SourceAlignInfo(Long.MIN_VALUE, Long.MAX_VALUE));
	}

	public SourceAlignInfo updateSourceStatus(SourceStatus sourceStatus) {
		Map<ExecutionAttemptID, SourceStatus> subGraphStatus = subGraphStatusMap.get(DEFAULT_SUB_GRAPH_ID);
		subGraphStatus.put(sourceStatus.getExecutionAttemptID(), sourceStatus);

		long currentTime = System.currentTimeMillis();
		if (currentTime - sourceAlignInterval >= lastStrategyTime) {
			lastStrategyTime = currentTime;
			doStrategy(currentTime);
		}

		return subGraphAlignInfoMap.get(DEFAULT_SUB_GRAPH_ID);
	}

	private void doStrategy(long currentTime) {
		Map<ExecutionAttemptID, SourceStatus> sourceStatusMap = subGraphStatusMap.get(DEFAULT_SUB_GRAPH_ID);

		long targetTime = currentTime + sourceAlignInterval;

		int timeoutNum = 0;
		int limitedNum = 0;

		boolean inited = false;

		SourceStatus slowestSource = null;
		SourceStatus fastestSource = null;
		SourceStatus predictSlowestSource = null;

		for (SourceStatus sourceStatus: sourceStatusMap.values()) {
			if (currentTime - sourceStatus.getGenerateTime() <= sourceAlignInterval) {
				if (!inited) {
					inited = true;
					fastestSource = sourceStatus;
					slowestSource = sourceStatus;
					predictSlowestSource = sourceStatus;
				} else if (sourceStatus.getProgress() < slowestSource.getProgress()) {
					slowestSource = sourceStatus;
				} else if (sourceStatus.getProgress() > fastestSource.getProgress()) {
					fastestSource = sourceStatus;
				} else if (sourceStatus.predictProgress(targetTime) < predictSlowestSource.predictProgress(targetTime)) {
					predictSlowestSource = sourceStatus;
				}

				limitedNum += sourceStatus.isLimited() ? 1 : 0;
			} else {
				++timeoutNum;
			}
		}

		if (!inited) {
			LOG.warn("Haven't received any source status. timeoutNum {}", timeoutNum);
		} else if (slowestSource.isLimited() || limitedNum == sourceStatusMap.size()) {
			subGraphAlignInfoMap.put(DEFAULT_SUB_GRAPH_ID,
				new SourceAlignInfo(Long.MIN_VALUE, getTargetProgressByRate(slowestSource, targetTime)));
			LOG.warn("Slowest source {} is limited. Don't need align. {}. limited number is {}",
				slowestSource, subGraphAlignInfoMap.get(DEFAULT_SUB_GRAPH_ID), limitedNum);
		} else if (shouldAlign(fastestSource, slowestSource)) {
			long targetProgress = getTargetProgress(predictSlowestSource, targetTime, subGraphAlignInfoMap.get(DEFAULT_SUB_GRAPH_ID));
			long targetProgressByRate = getTargetProgressByRate(slowestSource, targetTime);
			targetProgress = Math.min(targetProgressByRate, targetProgress);

			subGraphAlignInfoMap.put(DEFAULT_SUB_GRAPH_ID, new SourceAlignInfo(currentTime, targetTime, targetProgress));
			LOG.info("Timeout source number is {}, limited source number is {}, slowest source is {}, " +
				"fastest source is {}, sourceAlignInfo is {}",
				timeoutNum, limitedNum, slowestSource, fastestSource, subGraphAlignInfoMap.get(DEFAULT_SUB_GRAPH_ID));
		}
	}

	private boolean shouldAlign(SourceStatus fastestSource, SourceStatus slowestSource) {
		return (fastestSource.getProgress() - slowestSource.getProgress() >= maxProgressDiff);
	}

	private long getTargetProgress(SourceStatus predictSlowestSource, long targetTime,
									SourceAlignInfo lastSourceAlignInfo) {
		long targetProgress = lastSourceAlignInfo.getTargetProgress();

		long predictedTargetWatermark = predictSlowestSource.predictProgress(targetTime) + maxProgressDiff / 2;
		if (targetProgress == Long.MAX_VALUE || predictedTargetWatermark > targetProgress) {
			targetProgress = predictedTargetWatermark;
		}

		return targetProgress;
	}

	private long getTargetProgressByRate(SourceStatus slowestSource, long targetTime) {
		long result = progressRate <= 0 ? Long.MAX_VALUE
			: (long) (slowestSource.getProgress() + (sourceAlignInterval + targetTime - slowestSource.getGenerateTime()) * progressRate);
		if (result != Long.MAX_VALUE) {
			LOG.info("targetProgressByRate is {}", result);
		}
		return result;
	}
}
