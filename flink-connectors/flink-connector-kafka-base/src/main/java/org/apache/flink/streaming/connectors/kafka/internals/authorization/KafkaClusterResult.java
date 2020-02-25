
package org.apache.flink.streaming.connectors.kafka.internals.authorization;

import java.util.Objects;

/**
 * KafkaClusterResult used for storing kafka cluster result.
 */
public class KafkaClusterResult {
	private final int result;
	private final String errorMessage;
	private final String cluster;

	public KafkaClusterResult(int result, String errorMessage, String cluster) {
		this.result = result;
		this.errorMessage = errorMessage;
		this.cluster = cluster;
	}

	public int getResult() {
		return result;
	}

	public String getErrorMessage() {
		return errorMessage;
	}

	public String getCluster() {
		return cluster;
	}

	@Override
	public int hashCode() {
		return Objects.hash(result, errorMessage, cluster);
	}

	@Override
	public boolean equals(Object obj) {
		KafkaClusterResult other = (KafkaClusterResult) obj;
		return result == other.result &&
			Objects.equals(errorMessage, other.errorMessage) &&
			Objects.equals(cluster, other.cluster);
	}

	@Override
	public String toString() {
		return "KafkaClusterResult{" +
			"result=" + result +
			", errorMessage=" + errorMessage  +
			", cluster=" + cluster +
			"}";
	}
}
