package org.apache.flink.streaming.connectors.kafka;

import org.apache.commons.lang3.StringUtils;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A config to define sample number, sync tolerance time and how to extract timestamp from the record.
 */
public class KafkaSourceMetricConfig<T> implements Serializable {

	private static final long serialVersionUID = 241913102847571044L;

	private int sampleNumberPerMinute;

	private long syncToleranceTime;

	private Map<String, ExtractTimestampFunction<T>> extractTimestampFunctionMap;

	private KafkaSourceMetricConfig(int sampleNumberPerMinute, long syncToleranceTime, Map<String, ExtractTimestampFunction<T>> extractTimestampFunctionMap) {
		this.sampleNumberPerMinute = sampleNumberPerMinute;
		this.syncToleranceTime = syncToleranceTime;
		this.extractTimestampFunctionMap = extractTimestampFunctionMap;
	}

	public int getSampleNumberPerMinute() {
		return sampleNumberPerMinute;
	}

	public long getSyncToleranceTime() {
		return syncToleranceTime;
	}

	public Map<String, ExtractTimestampFunction<T>> getExtractTimestampFunctionMap() {
		return extractTimestampFunctionMap;
	}

	public static <T> Builder<T> builder() {
		return new Builder<>();
	}

	/**
	 * Builder for the {@link KafkaSourceMetricConfig}.
	 */
	public static final class Builder<T> {
		private int sampleNumberPerMinute = 128;

		private long syncToleranceTime = 5 * 1000;

		private Map<String, ExtractTimestampFunction<T>> extractTimestampFunctionMap;

		private Builder() {
			extractTimestampFunctionMap = new HashMap<>();
		}

		public Builder<T> setSampleNumberPerMinute(int sampleNumberPerMinute) {
			checkArgument(sampleNumberPerMinute > 0 && sampleNumberPerMinute <= 8000,
				"sampleNumber must be in range (0, 8000]");
			this.sampleNumberPerMinute = sampleNumberPerMinute;
			return this;
		}

		public Builder<T> setSyncToleranceTimeMs(long syncToleranceTime) {
			checkArgument(syncToleranceTime > 0, "syncToleranceTime must be greater than 0");
			this.syncToleranceTime = syncToleranceTime;
			return this;
		}

		public Builder<T> addExtractTimestampFunction(String timestampTag, ExtractTimestampFunction<T> extractTimestampFunction) {
			checkNotNull(extractTimestampFunction, "extractTimestampFunction must not be null");
			checkArgument(StringUtils.isNotEmpty(timestampTag), "timestampTag must not be null or empty");
			extractTimestampFunctionMap.put(timestampTag, extractTimestampFunction);
			return this;
		}

		public KafkaSourceMetricConfig<T> build() {
			checkArgument(!extractTimestampFunctionMap.isEmpty(), "timestampTag and extractTimestampFunction must be set");
			return new KafkaSourceMetricConfig<>(sampleNumberPerMinute, syncToleranceTime, extractTimestampFunctionMap);
		}
	}
}
