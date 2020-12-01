package org.apache.flink.runtime.util;

import java.util.HashMap;
import java.util.Map;

/**
 * ReservedGlobalAggregateName is used by system for inner control
 */
public enum ReservedGlobalAggregateName {
	SOURCE_STATUS("SourceStatus"),
	TWO_CLUSTERS_CONSUMER_TASK_NUM("twoClustersConsumerTaskNum"),
	FAILED_KAFKA_CONSUMER("failedKafkaConsumer"),
	TOTAL_FAIL_DESERIALIZED_RECORD_NUM("totalFailDeserializedRecordNum");

	private final String name;

	private static final Map<String, ReservedGlobalAggregateName> LOOK_UP = new HashMap<>();

	static {
		for (ReservedGlobalAggregateName reservedGlobalAggregateName : ReservedGlobalAggregateName.values()) {
			LOOK_UP.put(reservedGlobalAggregateName.toString(), reservedGlobalAggregateName);
		}
	}

	ReservedGlobalAggregateName(String name) {
		this.name = name;
	}

	public static ReservedGlobalAggregateName get(String name) {
		return LOOK_UP.get(name);
	}

	@Override
	public String toString() {
		return name;
	}
}
