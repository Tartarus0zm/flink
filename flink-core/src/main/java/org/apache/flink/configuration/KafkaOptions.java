package org.apache.flink.configuration;

import org.apache.flink.api.common.KafkaConfig;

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

	public static final ConfigOption<Boolean> CHECK_GROUP_ID_PREFIX =
		ConfigOptions.key("kafka.consumer.topic.check-groupId-prefix")
			.booleanType()
			.defaultValue(true)
			.withDescription("Whether to check kafka consumer groupId's prefix 'flink-'.");

	/**
	 * Use final.kafka.identifier to specify the cluster and topic which is separated by comma.
	 * If you need specify multi keys, add suffix .{index} (index is a number) after the key
	 * to distinguish between each other.
	 * The configs which prefix is final.kafka. and suffix is .{index} belong to the same identifier.
	 * A comprehensive and suggested example is as follow:
	 * final.kafka.identifier.0: af-log1,flink-default-sink
	 * final.kafka.cluster-topic.0: af-log1,hdp_for_ljg
	 * final.kafka.properties.0: max.request.size:5242880
	 */
	public static final ConfigOption<String> KAFKA_IDENTIFIER =
		ConfigOptions.key(KafkaConfig.KAFKA_FINAL_PREFIX + "identifier")
			.stringType()
			.noDefaultValue();

	/**
	 * Use final.kafka.cluster-topic to specify the final cluster and topic.
	 * If you need specify multi keys, add suffix .{index} (index is a number) after the key
	 * to distinguish between each other.
	 * The configs which prefix is final.kafka. and suffix is .{index} belong to the same identifier.
	 */
	public static final ConfigOption<String> KAFKA_CLUSTER_TOPIC =
		ConfigOptions.key(KafkaConfig.KAFKA_FINAL_PREFIX + "cluster-topic")
			.stringType()
			.noDefaultValue();

	/**
	 * Use final.kafka.properties to specify the final properties.
	 * If you need specify multi keys, add suffix .{index} (index is a number) after the key
	 * to distinguish between each other. The config value can be key-value pair separated by comma.
	 * The configs which prefix is final.kafka. and suffix is .{index} belong to the same identifier.
	 * For common property configs, use final.kafka.properties only and do not specify final.kafka.identifier
	 * Note: The properties can not distinguish consumer and producer for simplify since they do not effect each other.
	 *
	 */
	public static final ConfigOption<String> KAFKA_PROPERTIES =
		ConfigOptions.key(KafkaConfig.KAFKA_FINAL_PREFIX + "properties")
			.stringType()
			.noDefaultValue();

	public static final ConfigOption<Double> JOB_SINK_LIMIT_QPS =
		ConfigOptions.key("kafka.producer.job-sink-limit-QPS")
			.doubleType()
			.defaultValue(-1d)
			.withDescription("Limit sink's total qps. Default value -1 means no limit.");

	public static final ConfigOption<String> KWAI_KAFKA_CONSUMER_STRATEGY =
		ConfigOptions.key("kafka.consumer.strategy")
			.stringType()
			.defaultValue("FlinkKafkaConsumer010")
			.withDescription("We provided a unified kafka consumer api for user, this consumer is a proxy for kafka consumer." +
				"default is low level consumer.");

	public static final ConfigOption<String> CONSUME_OFFSET_STRATEGY =
		ConfigOptions.key(ConfigConstants.DEFAULT_DYNAMIC_CONF_PREFIX + ".kwai.kafka.consumer.offset.strategy")
			.stringType()
			.noDefaultValue()
			.withDescription("The offset strategy for the Kafka consumer. Supported values are:\n" +
				" - 'latest': Start consuming from the latest offset.\n" +
				" - 'earliest': Start consuming from the earliest offset available in the topic.\n" +
				" - '<timestamp_ms>': Start consuming from the offset closest to the given timestamp in milliseconds.\n");

	public static final ConfigOption<Boolean> ENABLE_CHECKPOINT_REQUIREMENT_FOR_OFFSET_STRATEGY =
		ConfigOptions.key(ConfigConstants.DEFAULT_DYNAMIC_CONF_PREFIX + ".kafka.offset.strategy.checkpoint.check")
			.booleanType()
			.defaultValue(true)
			.withDescription("Whether to enable the checkpoint requirement check when setting the offset strategy " +
				"for Kafka consumer. If set to false, users can configure offset strategies without enabling checkpoint.");

}
