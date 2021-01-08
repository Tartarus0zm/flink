package org.apache.flink.streaming.connectors.kafka;

import org.apache.flink.runtime.metrics.IncrementRecordLatency;
import org.apache.flink.runtime.metrics.IncrementRecordLatencyDistributions;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A collection of kafka source latency metrics.
 */
public class KafkaSourceMetrics {
	private IncrementRecordLatency kafkaSourceLatency;
	private IncrementRecordLatencyDistributions kafkaSourceLatencyDistributions;
	private IncrementRecordLatency kafkaSourceOutOfOrderLatency;
	private IncrementRecordLatencyDistributions  kafkaSourceOutOfOrderLatencyDistributions;

	public KafkaSourceMetrics(IncrementRecordLatency kafkaSourceLatency,
								IncrementRecordLatencyDistributions kafkaSourceLatencyDistributions,
								IncrementRecordLatency kafkaSourceOutOfOrderLatency,
								IncrementRecordLatencyDistributions kafkaSourceOutOfOrderLatencyDistributions) {
		this.kafkaSourceLatency = checkNotNull(kafkaSourceLatency);
		this.kafkaSourceLatencyDistributions = checkNotNull(kafkaSourceLatencyDistributions);
		this.kafkaSourceOutOfOrderLatency = checkNotNull(kafkaSourceOutOfOrderLatency);
		this.kafkaSourceOutOfOrderLatencyDistributions = checkNotNull(kafkaSourceOutOfOrderLatencyDistributions);
	}

	public void updateKafkaSourceLatency(long value) {
		kafkaSourceLatency.update(value);
	}

	public void updateKafkaSourceLatencyDistributions(long value) {
		kafkaSourceLatencyDistributions.update(value);
	}

	public void updateKafkaSourceOutOfOrderLatency(long value) {
		kafkaSourceOutOfOrderLatency.update(value);
	}

	public void updateKafkaSourceOutOfOrderLatencyDistributions(long value) {
		kafkaSourceOutOfOrderLatencyDistributions.update(value);
	}
}
