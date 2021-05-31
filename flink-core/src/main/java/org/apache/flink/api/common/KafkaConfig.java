package org.apache.flink.api.common;

import org.apache.flink.configuration.Configuration;

import java.io.Serializable;

import static org.apache.flink.util.Preconditions.checkArgument;

public class KafkaConfig implements Serializable {
	private static final long serialVersionUID = 1L;

	public static final String KAFKA_FINAL_PREFIX = Configuration.FORCE_OVERRIDE_PREFIX + "kafka.";

	private double samplingLossRate;
	private int maxFailDeserializedRecordNum;
	private long failDeserializedInterval;
	private long maxSourceWatermarkDiff = Long.MAX_VALUE;
	private long maxKafkaTimestampDiff = Long.MAX_VALUE;
	private double progressRate = -1;
	private double jobSourceLimitQPS = -1;
	private long sourceAlignInterval = 10_000L;
	private boolean sourceParallelismNormalization = true;
	private String jobRuntimeDomain = "production";

	public double getSamplingLossRate() {
		return samplingLossRate;
	}

	public void setSamplingLossRate(double samplingLossRate) {
		checkArgument(samplingLossRate <= 1 && samplingLossRate >= 0,
			"samplingLossRate should be in [0, 1]");
		this.samplingLossRate = samplingLossRate;
	}

	public int getMaxFailDeserializedRecordNum() {
		return maxFailDeserializedRecordNum;
	}

	public void setMaxFailDeserializedRecordNum(int maxFailDeserializedRecordNum) {
		checkArgument(maxFailDeserializedRecordNum >= 0,
			"maxFailDeserializedRecordNum should not be negative.");
		this.maxFailDeserializedRecordNum = maxFailDeserializedRecordNum;
	}

	public long getFailDeserializedInterval() {
		return failDeserializedInterval;
	}

	public void setFailDeserializedInterval(long failDeserializedInterval) {
		this.failDeserializedInterval = failDeserializedInterval;
	}

	public long getMaxSourceWatermarkDiff() {
		return maxSourceWatermarkDiff;
	}

	public void setMaxSourceWatermarkDiff(long maxSourceWatermarkDiff) {
		checkArgument(maxSourceWatermarkDiff >= 0,
			"maxSourceWatermarkDiff should not be negative.");
		this.maxSourceWatermarkDiff = maxSourceWatermarkDiff;
	}

	public long getMaxKafkaTimestampDiff() {
		return maxKafkaTimestampDiff;
	}

	public void setMaxKafkaTimestampDiff(long maxKafkaTimestampDiff) {
		checkArgument(maxKafkaTimestampDiff >= 0,
			"maxKafkaTimestampDiff should not be negative.");
		this.maxKafkaTimestampDiff = maxKafkaTimestampDiff;
	}

	public double getProgressRate() {
		return progressRate;
	}

	public void setProgressRate(double progressRate) {
		checkArgument(progressRate < 0 || progressRate > 1,
			"progressRate should be negative or bigger than 1 to catch up with latest data.");
		this.progressRate = progressRate;
	}

	public double getJobSourceLimitQPS() {
		return jobSourceLimitQPS;
	}

	public void setJobSourceLimitQPS(double jobSourceLimitQPS) {
		this.jobSourceLimitQPS = jobSourceLimitQPS;
	}

	public long getSourceAlignInterval() {
		return sourceAlignInterval;
	}

	public void setSourceAlignInterval(long sourceAlignInterval) {
		this.sourceAlignInterval = sourceAlignInterval;
	}

	public boolean isSourceParallelismNormalization() {
		return sourceParallelismNormalization;
	}

	public void setSourceParallelismNormalization(boolean sourceParallelismNormalization) {
		this.sourceParallelismNormalization = sourceParallelismNormalization;
	}

	public String getJobRuntimeDomain() {
		return this.jobRuntimeDomain;
	}

	public void setJobRuntimeDomain(String jobRuntimeDomain) {
		this.jobRuntimeDomain = jobRuntimeDomain;
	}
}
