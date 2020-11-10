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
}
