package org.apache.flink.api.common;

import java.io.Serializable;

import static org.apache.flink.util.Preconditions.checkArgument;

public class KafkaConfig implements Serializable {
	private static final long serialVersionUID = 1L;

	private double samplingLossRate;
	private int maxFailDeserializedRecordNum;
	private long failDeserializedInterval;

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
}
