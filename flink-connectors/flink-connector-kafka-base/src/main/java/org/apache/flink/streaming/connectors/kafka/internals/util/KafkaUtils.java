package org.apache.flink.streaming.connectors.kafka.internals.util;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.HttpUtil;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

import static org.apache.flink.streaming.connectors.kafka.internals.util.HttpUtil.GET_KAFKA_TOPIC_CLUSTER_BY_BROKERS_API;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Kwai kafka related.
 */
@Internal
public class KafkaUtils {

	private static final Logger LOG = LoggerFactory.getLogger(KafkaUtils.class);

	public static final String UNKNOWN = "unknown";
	public static final String KWAI_KAFKA_TOPIC_CLUSTER = "kwai.kafka.topic.cluster";
	public static final String DELIMITER = ":";
	public static final String BOOTSTRAP_SERVERS = "bootstrap.servers";

	private KafkaUtils() {}

	public static String getKafkaClusterResult(String brokerList, String jobDomain) throws Exception {
		checkNotNull(brokerList);

		String cluster = "";
		if (StringUtils.isEmpty(jobDomain)) {
			LOG.warn("getKafkaClusterResult got illegal domain:{}", jobDomain);
			return cluster;
		}
		String payload = "brokers=" + brokerList;
		String response = HttpUtil.qingtengHttpGet(jobDomain , GET_KAFKA_TOPIC_CLUSTER_BY_BROKERS_API + payload);
		return JsonUtil.parseKafkaClusterResult(response);
	}

	public static void updateCluster(Properties properties, String jobDomain) {
		String brokers = properties.getProperty(BOOTSTRAP_SERVERS);
		if (brokers == null) {
			LOG.warn("Brokers should not be null.");
			if (!properties.containsKey(KWAI_KAFKA_TOPIC_CLUSTER)) {
				properties.setProperty(KWAI_KAFKA_TOPIC_CLUSTER, UNKNOWN);
			}
			return;
		}

		if (!properties.containsKey(KWAI_KAFKA_TOPIC_CLUSTER)){
			String topicCluster = getTopicCluster(brokers, jobDomain);
			properties.setProperty(KWAI_KAFKA_TOPIC_CLUSTER, topicCluster);
		}
	}

	private static String getTopicCluster(String brokerList, String jobDomain) {
		String cluster = null;
		try {
			cluster = getKafkaClusterResult(brokerList, jobDomain);
		} catch (Exception e) {
			LOG.warn("Fail to get kafka topic's cluster with brokers {}", brokerList, e);
		}
		return StringUtils.isNotEmpty(cluster)
			? cluster : UNKNOWN;
	}
}
