package org.apache.flink.runtime.metrics;

import java.util.HashMap;

/**
 * The IncrementRecordLatency objects are used to store recent period latency information and
 * will reset latencyStats when calling getValue().
 */
public class IncrementRecordLatency extends RecordLatency {

	public IncrementRecordLatency(int historySize) {
		super(historySize);
	}

	@Override
	public HashMap<String, Double> getValue() {
		HashMap<String, Double> sourceStatistics = super.getValue();
		latencyStats.clear();
		return sourceStatistics;
	}
}
