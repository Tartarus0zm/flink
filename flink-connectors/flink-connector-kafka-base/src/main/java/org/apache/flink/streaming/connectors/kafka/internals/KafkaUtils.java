package org.apache.flink.streaming.connectors.kafka.internals;

import org.apache.flink.streaming.connectors.kafka.internals.authorization.HttpUtil;
import org.apache.flink.streaming.connectors.kafka.internals.authorization.JsonUtil;
import org.apache.flink.streaming.connectors.kafka.internals.authorization.KafkaClusterResult;

import static org.apache.flink.util.Preconditions.checkNotNull;

//CHECKSTYLE:OFF: JavadocType
public class KafkaUtils {

	public static final String UNKNOWN = "unknown";

	public static final String DELIMITER = ":";

	public static KafkaClusterResult getKafkaClusterResult(String brokerList) throws Exception {
		checkNotNull(brokerList);
		String response  = HttpUtil.sendGet(HttpUtil.QINGTENG_KAFKA_CLUSTER_URL, "/cluster?brokers=" + brokerList);
		return JsonUtil.parseKafkaClusterResult(response);
	}

	private KafkaUtils() {}
}
//CHECKSTYLE:ON: JavadocType
