package org.apache.flink.streaming.connectors.kafka.internals.util;

import org.apache.flink.annotation.Internal;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JsonUtil used for creating or parsing json.
 */
@Internal
public class JsonUtil {

	private static final Logger LOG = LoggerFactory.getLogger(JsonUtil.class);

	private JsonUtil() {}

	public static String parseKafkaClusterResult(String response) {
		if (StringUtils.isEmpty(response)) {
			throw new RuntimeException("Kafka cluster response is null or empty.");
		}

		String cluster = null;
		JsonObject rawJsonObject = new JsonParser().parse(response).getAsJsonObject();

		if (!rawJsonObject.has("code") ||
			rawJsonObject.get("code").getAsInt() != 0) {
			String errorMessage = rawJsonObject.has("message") ? rawJsonObject.get("message").getAsString() : null;
			throw new RuntimeException("Kafka cluster response has a error message:" + errorMessage);
		}

		try {
			cluster = rawJsonObject.has("data") ? rawJsonObject.get("data").getAsString() : null;
		} catch (Exception e) {
			LOG.warn("Parse kafka cluster result got Exception", e);
		}

		return cluster;
	}
}
