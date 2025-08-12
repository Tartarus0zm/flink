/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.api.common;

import java.io.Serializable;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * Configuration class for Kafka-related settings.
 *
 * <p>This class holds various configuration parameters for Kafka consumers and producers.
 */
public class KafkaConfig implements Serializable {
    private static final long serialVersionUID = 1L;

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
        checkArgument(
                samplingLossRate <= 1 && samplingLossRate >= 0,
                "samplingLossRate should be in [0, 1]");
        this.samplingLossRate = samplingLossRate;
    }

    public int getMaxFailDeserializedRecordNum() {
        return maxFailDeserializedRecordNum;
    }

    public void setMaxFailDeserializedRecordNum(int maxFailDeserializedRecordNum) {
        checkArgument(
                maxFailDeserializedRecordNum >= 0,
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
        checkArgument(
                maxSourceWatermarkDiff >= 0, "maxSourceWatermarkDiff should not be negative.");
        this.maxSourceWatermarkDiff = maxSourceWatermarkDiff;
    }

    public long getMaxKafkaTimestampDiff() {
        return maxKafkaTimestampDiff;
    }

    public void setMaxKafkaTimestampDiff(long maxKafkaTimestampDiff) {
        checkArgument(maxKafkaTimestampDiff >= 0, "maxKafkaTimestampDiff should not be negative.");
        this.maxKafkaTimestampDiff = maxKafkaTimestampDiff;
    }

    public double getProgressRate() {
        return progressRate;
    }

    public void setProgressRate(double progressRate) {
        checkArgument(
                progressRate < 0 || progressRate > 1,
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
