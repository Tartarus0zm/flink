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

	public static final ConfigOption<Long> MAX_SOURCE_WATERMARK_DIFF =
		ConfigOptions.key("kafka.consumer.fetcher.max-source-watermark-diff")
			.longType()
			.defaultValue(Long.MAX_VALUE)
			.withDescription("The max watermark diff between all kafka source tasks. " +
				"If both max-source-watermark-diff and max-kafka-timestamp-diff are set, use max-source-watermark-diff");

	public static final ConfigOption<Long> MAX_KAFKA_TIMESTAMP_DIFF =
		ConfigOptions.key("kafka.consumer.fetcher.max-kafka-timestamp-diff")
			.longType()
			.defaultValue(Long.MAX_VALUE)
			.withDescription("The max watermark diff between all kafka source tasks." +
				"If both max-source-watermark-diff and max-kafka-timestamp-diff are set, use max-source-watermark-diff");

	public static final ConfigOption<Long> SOURCE_ALIGN_INTERVAL =
		ConfigOptions.key("kafka.consumer.fetcher.source-align-interval")
			.longType()
			.defaultValue(10_000L)
			.withDescription("The interval to report SourceStatus to SourceCoordinator for alignment.");

	public static final ConfigOption<Double> SOURCE_PROGRESS_RATE =
		ConfigOptions.key("kafka.consumer.fetcher.source-progress-rate")
			.doubleType()
			.defaultValue(-1d)
			.withDescription("The progress rate when processing history data. If neither max-source-watermark-diff " +
				"or max-kafka-timestamp-diff is set, max-progress-diff will be 5 minute to align sources");

	public static final ConfigOption<Double> JOB_SOURCE_LIMIT_QPS =
		ConfigOptions.key("kafka.consumer.fetcher.job-source-limit-QPS")
			.doubleType()
			.defaultValue(-1d)
			.withDescription("Limit source's total qps. Default value -1 means no limit.");

	public static final ConfigOption<Boolean> SOURCE_PARALLELISM_NORMALIZATION =
		ConfigOptions.key("kafka.consumer.source.parallelism-normalization")
			.booleanType()
			.defaultValue(true)
			.withDescription("Indicate whether to enable source parallelism normalization. "
				+ "If true, it will make sure that the source's parallelism is less than or equal to "
				+ "the number of the kafka topic's partitions which the source consumes.");

	public static final ConfigOption<Boolean> CHECK_STATE_COMPATIBILITY =
		ConfigOptions.key("kafka.consumer.topic.check-state-compatibility")
			.booleanType()
			.defaultValue(true)
			.withDescription("Whether to check kafka consumer topic compatibility.");
}
