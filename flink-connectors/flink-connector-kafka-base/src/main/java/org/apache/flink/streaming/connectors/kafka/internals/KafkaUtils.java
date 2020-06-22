package org.apache.flink.streaming.connectors.kafka.internals;

import org.apache.flink.streaming.connectors.kafka.internals.authorization.HttpUtil;
import org.apache.flink.streaming.connectors.kafka.internals.authorization.JsonUtil;
import org.apache.flink.streaming.connectors.kafka.internals.authorization.KafkaClusterResult;

import static org.apache.flink.util.Preconditions.checkNotNull;

//CHECKSTYLE:OFF: JavadocType
public class KafkaUtils {

	public static final String UNKNOWN = "unknown";
	public static final String KWAI_KAFKA_TOPIC_CLUSTER = "kwai.kafka.topic.cluster";
	public static final String DELIMITER = ":";

	public static KafkaClusterResult getKafkaClusterResult(String brokerList) throws Exception {
		checkNotNull(brokerList);
		String response  = HttpUtil.sendGet(HttpUtil.QINGTENG_KAFKA_CLUSTER_URL, "/broker/cluster?brokers=" + brokerList);
		return JsonUtil.parseKafkaClusterResult(response);
	}

	public static String getKafkaClusterBrokers(String cluster) throws Exception {
		checkNotNull(cluster);
		String response = HttpUtil.sendGet(HttpUtil.QINGTENG_KAFKA_CLUSTER_URL, "/brokers_c?clusterName=" + cluster);
		return JsonUtil.parseKafkaClusterBrokers(response);
	}

	private KafkaUtils() {}
}
//CHECKSTYLE:ON: JavadocType
