package org.apache.flink.streaming.connectors.kafka.internals.authorization;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * JsonUtil used for creating or parsing json.
 */
public class JsonUtil {

	private static final Logger LOG = LoggerFactory.getLogger(JsonUtil.class);

	public static String createPayloadJson(String owners, String secretKey, List<JsonObject> resources) throws Exception {
		checkNotNull(owners);
		checkNotNull(secretKey);
		checkNotNull(resources);

		if (owners.isEmpty() || resources.size() <= 0) {
			return null;
		}

		return new Gson().toJson(new AuthorizationPayload(Arrays.asList(owners.split(",")), secretKey, resources));
	}

	public static JsonObject createResourceUrnJson(String cluster, String topic) {
		checkNotNull(cluster);
		checkNotNull(topic);

		JsonObject jsonObject = new JsonObject();
		jsonObject.addProperty("resourceUrn", "ks:kafka/topic:" + cluster + "/" + topic);
		jsonObject.addProperty("action", "READ");

		return jsonObject;
	}

	public static List<AuthorizationResult> parseAuthorizationResult(String response) {
		if (response == null || response.isEmpty()) {
			throw new RuntimeException("Authorization center response is null or empty.");
		}

		List<AuthorizationResult> result = new ArrayList<>();
		JsonObject rawJsonObject = new JsonParser().parse(response).getAsJsonObject();

		if (rawJsonObject.size() != 3) {
			throw new IllegalArgumentException("Raw authorization result has wrong number of fields");
		}

		int code = rawJsonObject.get("code").getAsInt();
		String message = rawJsonObject.get("message").getAsString();

		if (code != 0) {
			throw new RuntimeException("Authorization center response has a error message:" + message);
		}

		JsonArray jsonArray = rawJsonObject.getAsJsonArray("data");

		if (jsonArray == null) {
			throw new RuntimeException("Authorization result does not have the 'data' field.");
		}

		for (int i = 0; i < jsonArray.size(); i++) {
			JsonObject jsonObject = jsonArray.get(i).getAsJsonObject();
			String[] resourceUrn = jsonObject.get("resourceUrn").getAsString().replaceAll("ks:kafka/topic:", "").split("/");

			if (resourceUrn.length != 2) {
				throw new IllegalArgumentException("resourceUrn result has wrong number of fields");
			}

			AuthorizationResult authorizationResult = null;

			if (!jsonObject.get("result").getAsBoolean()) {
				throw new RuntimeException("Don't have authorization for topic: " + resourceUrn[1] + " in cluster: " + resourceUrn[0] +
					". Please make sure all of the owners for this application have the authorization for the topic.");
			}

			if (!jsonObject.has("token")) {
				throw new RuntimeException("The result is true but doesn't have token for topic: " + resourceUrn[1] + " in cluster: " + resourceUrn[0] +
					".");
			}

			if (!jsonObject.has("keyName")) {
				throw new RuntimeException("The result is true but doesn't have keyName for topic: " + resourceUrn[1] + " in cluster: " + resourceUrn[0] +
					".");
			}

			authorizationResult = new AuthorizationResult(resourceUrn[0],
				resourceUrn[1],
				jsonObject.get("result").getAsBoolean(),
				jsonObject.get("token").getAsString(),
				jsonObject.get("keyName").getAsString());

			result.add(authorizationResult);
		}

		return result;
	}

	public static KafkaClusterResult parseKafkaClusterResult(String response) {
		if (response == null || response.isEmpty()) {
			throw new RuntimeException("Kafka cluster response is null or empty.");
		}

		KafkaClusterResult kafkaClusterResult = null;
		JsonObject rawJsonObject = new JsonParser().parse(response).getAsJsonObject();
		int result = rawJsonObject.get("result").getAsInt();
		String errorMessage = rawJsonObject.get("error_msg").getAsString();

		if (result != 1) {
			throw new RuntimeException("Kafka cluster response has a error message:" + errorMessage);
		}

		try {
			String cluster = rawJsonObject.get("data").getAsString();
			kafkaClusterResult = new KafkaClusterResult(result, errorMessage, cluster);
		} catch (Exception e) {
			LOG.warn("Parse kafka cluster result got Exception", e);
		}

		return kafkaClusterResult;
	}

	public static String parseKafkaClusterBrokers(String response) {
		if (response == null || response.isEmpty()) {
			throw new RuntimeException("kafka cluster brokers is null or empty.");
		}

		JsonObject rawJsonObject = new JsonParser().parse(response).getAsJsonObject();
		JsonArray list = rawJsonObject.get("data").getAsJsonObject().get("list").getAsJsonArray();
		List<String> brokers = new ArrayList<>();
		for (int i = 0; i < Math.min(5, list.size()); i++) {
			String broker = list.get(i).getAsJsonObject().get("broker").getAsString();
			brokers.add(broker);
		}
		return StringUtils.join(brokers, ",");
	}

	private static class AuthorizationPayload {
		private List<String> userNames;
		private String secretKey;
		private List<JsonObject> resources;
		AuthorizationPayload(List<String> userNames, String secretKey, List<JsonObject> resources) {
			this.userNames = userNames;
			this.secretKey = secretKey;
			this.resources = resources;
		}
	}
}
