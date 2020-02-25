package org.apache.flink.streaming.connectors.kafka.internals.authorization;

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
