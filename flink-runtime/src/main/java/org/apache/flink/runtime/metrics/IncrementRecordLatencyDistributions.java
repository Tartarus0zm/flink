package org.apache.flink.runtime.metrics;

import org.apache.flink.metrics.Gauge;

import java.util.HashMap;
import java.util.Map;

/**
 * IncrementRecordLatencyDistributions objects are used to store recent period latency distributions and
 * will reset latencyDistributions when calling getValue().
 */
public class IncrementRecordLatencyDistributions implements Gauge<HashMap<String, Double>> {

	/** bucket for 5s, 10s, 30s, 60s, 120s, 300s. */
	private Map<String, Double> latencyDistributions;

	public IncrementRecordLatencyDistributions() {
		latencyDistributions = new HashMap<>();
	}

	public void update(long value) {
		String latencyBucketTag = getBucketTag(value);
		latencyDistributions.put(latencyBucketTag, latencyDistributions.getOrDefault(latencyBucketTag, 0.0) + 1);
	}

	@Override
	public HashMap<String, Double> getValue() {
		HashMap<String, Double> sourceStatistics = new HashMap<>(latencyDistributions);
		latencyDistributions.clear();

		return sourceStatistics;
	}

	private String getBucketTag(long value) {
		if (value > 300000) {
			return "bucket300";
		} else if (value > 120000) {
			return "bucket120";
		} else if (value > 60000) {
			return "bucket60";
		} else if (value > 30000) {
			return "bucket30";
		} else if (value > 10000) {
			return "bucket10";
		} else if (value > 5000) {
			return "bucket5";
		} else {
			return "bucket0";
		}
	}
}
