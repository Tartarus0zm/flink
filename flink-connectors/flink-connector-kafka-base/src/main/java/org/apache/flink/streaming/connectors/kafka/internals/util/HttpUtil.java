package org.apache.flink.streaming.connectors.kafka.internals.util;

import org.apache.flink.annotation.Internal;

/**
 * HttpUtil used for sending http request.
 */
@Internal
public class HttpUtil {

	private HttpUtil() {}

	public static final String GET_KAFKA_TOPIC_CLUSTER_BY_BROKERS_API = "/kafka-restful-service-http/api/kafka/topicconsumer/broker/queryClusterByBrokers?";
}
