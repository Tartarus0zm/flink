package org.apache.flink.configuration;

/**
 * Kafka config.
 */
public class KafkaOptions {
	public static final ConfigOption<Double> SAMPLING_LOSS_RATE =
		ConfigOptions.key("kafka.consumer.fetcher.sampling-loss-rate")
			.doubleType()
			.defaultValue(0.0)
			.withDescription("Assign loss rate when sampling kafka source.");

	public static final ConfigOption<Integer> MAX_FAIL_DESERIALIZED_RECORD_NUM =
		ConfigOptions.key("kafka.consumer.fetcher.max-fail-deserialized-record-num")
		.intType()
		.defaultValue(0)
		.withDescription("Allowed max number of records which is failed to deserialize.");

	public static final ConfigOption<Long> FAIL_DESERIALIZED_INTERVAL =
		ConfigOptions.key("kafka.consumer.fetcher.fail-deserialized-interval")
			.longType()
			.defaultValue(-1L)
			.withDescription("Time window in milliseconds which defines the max number of records which is failed to " +
				"deserialize. Set this value to -1 in order to count globally.");
}
