package org.apache.flink.streaming.connectors.kafka.internals.authorization;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.flink.streaming.connectors.kafka.config.KafkaConnectorConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * AuthorizationResult used for storing authorization result.
 */
public class AuthorizationResult {
	private final String cluster;
	private final String topic;
	private final boolean result;
	private final String token;
	private final String keyName;

	public AuthorizationResult(String cluster, String topic, boolean result, String token, String keyName) {
		this.cluster = cluster;
		this.topic = topic;
		this.result = result;
		this.token = token;
		this.keyName = keyName;
	}

	public String getCluster() {
		return cluster;
	}

	public String getTopic() {
		return topic;
	}

	public boolean getResult() {
		return result;
	}

	public String getToken() {
		return token;
	}

	public String getKeyName() {
		return keyName;
	}

	public static List<AuthorizationResult> parseAuthorizationResult(
		String owners, String groupId, String authType, String response) {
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
					(KafkaConnectorConfig.KWAI_AUTH_TYPE.defaultValue().equals(authType)
					? ". Please make sure group : " + groupId : ". Please make sure all of the owners: " + owners)
					+ " for this application have the authorization for the topic." +
					"To solve the problem, refer to the documentation https://docs.corp.kuaishou.com/k/home/VNyfSmvKp7tE/fcADuRjM2JhdUyX-9kVickJBw#section=h.bdnjhxo8qo8z");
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

	@Override
	public int hashCode() {
		return Objects.hash(cluster, topic, result, token, keyName);
	}

	@Override
	public boolean equals(Object obj) {
		AuthorizationResult other = (AuthorizationResult) obj;
		return Objects.equals(cluster, other.cluster) &&
			Objects.equals(topic, other.topic) &&
			result == other.result &&
			Objects.equals(token, other.token) &&
			Objects.equals(keyName, other.keyName);
	}

	@Override
	public String toString() {
		return "AuthorizationResult{" +
			"cluster=" + cluster +
			", topic=" + topic  +
			", result=" + result +
			", token=" + token +
			", keyName=" + keyName +
			"}";
	}
}
