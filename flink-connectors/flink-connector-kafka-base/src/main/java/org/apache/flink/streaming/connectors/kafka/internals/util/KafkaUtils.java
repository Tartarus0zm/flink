package org.apache.flink.streaming.connectors.kafka.internals.util;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.KafkaConfig;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.util.HttpUtil;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Map;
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

	public static String getFinalTopic(Configuration conf, String topicKey, String defaultTopic) {
		return getFinalTopics(conf, topicKey, Collections.singletonList(defaultTopic)).get(0);
	}

	public static List<String> getFinalTopics(Configuration conf, String topicKey, List<String> defaultTopics) {
		Map<String, String> finalKafkaConf = conf.getFromPrefix(KafkaConfig.KAFKA_FINAL_PREFIX);
		String finalTopic = finalKafkaConf.get(topicKey);
		if (finalTopic != null) {
			LOG.warn("{} is set {} to override previous {}", topicKey, finalTopic, defaultTopics);
			return Collections.singletonList(finalTopic);
		} else {
			return defaultTopics;
		}
	}

	public static Properties getFinalProps(Configuration conf, String propertyPrefix, Properties defaultProps) {
		Map<String, String> finalKafkaConf = conf.getFromPrefix(KafkaConfig.KAFKA_FINAL_PREFIX);

		for (Map.Entry<String, String> entry: finalKafkaConf.entrySet()) {
			String key = entry.getKey();
			String value = entry.getValue();
			if (key.startsWith(propertyPrefix)) {
				String finalKey = key.replace(propertyPrefix, "");
				LOG.warn("{} is set {} to override previous {}", key, value, defaultProps.getProperty(finalKey));
				defaultProps.put(finalKey, value);
			}
		}
		return defaultProps;
	}

	// Call url may be heavy for constructor.
	public static void updateClusterAndBrokers(Configuration conf, String clusterKey, Properties defaultProperties) {
		Map<String, String> finalKafkaConf = conf.getFromPrefix(KafkaConfig.KAFKA_FINAL_PREFIX);
		String finalCluster = finalKafkaConf.get(clusterKey);
		String defaultCluster = defaultProperties.getProperty(KWAI_KAFKA_TOPIC_CLUSTER);
		String domain = conf.get(RestOptions.JOB_RUNNTIME_DOMAIN);

		if (finalCluster != null && !finalCluster.equals(defaultCluster)) {
			LOG.warn("{} is set {} to override previous {}", clusterKey, finalCluster, defaultCluster);
			defaultProperties.put(KWAI_KAFKA_TOPIC_CLUSTER, finalCluster);
			try {
				defaultProperties.put(BOOTSTRAP_SERVERS, getBrokers(domain, finalCluster));
			} catch (Exception e) {
				throw new RuntimeException("Fail to get kafka brokers for cluster " + finalCluster, e);
			}
		} else {
			updateCluster(defaultProperties, domain);
		}
	}

	private static String getBrokers(String domain, String clusterName) {
		String result;
		try {
			result = HttpUtil.qingtengHttpGet(domain, HttpUtil.QINGTENG_GET_BOOTSTRAPS + "?cluster=" + clusterName);
		} catch (Exception e) {
			throw new RuntimeException("Fail to get brokers for kafka cluster " + clusterName, e);
		}

		JsonObject response = new JsonParser().parse(result).getAsJsonObject();
		if (response.get("code").getAsInt() == 0
			&& response.get("data") != null
			&& response.get("data").getAsJsonObject().get("bootstrap") != null) {
				return response.get("data").getAsJsonObject().get("bootstrap").getAsString();
		} else {
			throw new RuntimeException("Fail to get brokers for kafka cluster " + clusterName);
		}
	}
}
