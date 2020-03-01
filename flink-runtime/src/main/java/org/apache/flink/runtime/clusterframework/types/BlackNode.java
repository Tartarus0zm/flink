package org.apache.flink.runtime.clusterframework.types;

import javax.annotation.Nonnull;
import java.io.Serializable;
import java.util.Objects;

/**
 * An event shows a black node.
 */
public class BlackNode implements Serializable {
	private static final long serialVersionUID = 7427692392527684425L;

	@Nonnull
	private final String hostName;
	private final ResourceID containerId;
	private final long timestamp;

	public BlackNode(@Nonnull String hostName, ResourceID containerId) {
		this.hostName = hostName;
		this.containerId = containerId;
		this.timestamp = System.currentTimeMillis();
	}

	public BlackNode(@Nonnull String hostName, ResourceID containerId, long timestamp) {
		this.hostName = hostName;
		this.containerId = containerId;
		this.timestamp = timestamp;
	}

	public String getHostName() {
		return hostName;
	}

	public ResourceID getContainerId() {
		return containerId;
	}

	public long getTimestamp() {
		return timestamp;
	}

	@Override
	public boolean equals(Object o) {
		if (this == o) {
			return true;
		}
		if (o == null || getClass() != o.getClass()) {
			return false;
		}
		BlackNode blackNode = (BlackNode) o;
		return timestamp == blackNode.timestamp &&
			Objects.equals(hostName, blackNode.hostName) &&
			Objects.equals(containerId, blackNode.containerId);
	}

	@Override
	public int hashCode() {
		return Objects.hash(hostName, containerId, timestamp);
	}

	@Override
	public String toString() {
		return "BlackNode{" +
			"hostName='" + hostName + '\'' +
			", containerId=" + containerId +
			", timestamp=" + timestamp +
			'}';
	}
}
