package org.apache.flink.runtime.clusterframework.types;

import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.io.network.netty.exception.TransportException;
import org.apache.flink.runtime.taskmanager.TaskManagerExceptionMessages;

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

	// If true, add host to blacklist and kill all the containers on it.
	private final boolean totalBad;

	public BlackNode(@Nonnull String hostName, ResourceID containerId) {
		this.hostName = hostName;
		this.containerId = containerId;
		this.timestamp = System.currentTimeMillis();
		this.totalBad = false;
	}

	public BlackNode(@Nonnull String hostName, ResourceID containerId, long timestamp) {
		this.hostName = hostName;
		this.containerId = containerId;
		this.timestamp = timestamp;
		this.totalBad = false;
	}

	public BlackNode(@Nonnull String hostName, boolean totalBad) {
		this.hostName = hostName;
		this.totalBad = totalBad;
		this.timestamp = System.currentTimeMillis();
		this.containerId = null;
	}

	public static BlackNode extract(Execution execution, Throwable throwable) {
		if (isConnectionError(throwable)) {
			// TaskManager may be lost.
			return getConnectNode(throwable.getMessage());
		} else {
			// TaskManager's task fails.
			return getCurrentNode(execution);
		}
	}

	private static boolean isConnectionError(Throwable throwable) {
		return (throwable instanceof TransportException
			|| (throwable.getMessage() != null
				&& (throwable.getMessage().contains(TaskManagerExceptionMessages.TASKMANAGER_LOST_MESSAGE2)
					|| throwable.getMessage().contains(TaskManagerExceptionMessages.TASKMANAGER_CLOSED_MESSAGE))));
	}

	private static BlackNode getConnectNode(String message) {
		String hostname = TaskManagerExceptionMessages.getHostnameFromExecptionMessage(message);
		return hostname == null ? null : new BlackNode(hostname, null);
	}

	private static BlackNode getCurrentNode(Execution execution) {
		if (execution == null
			|| execution.getAssignedResourceLocation() == null
			|| execution.getAssignedResourceLocation().getFQDNHostname() == null) {
			return null;
		} else {
			return new BlackNode(execution.getAssignedResourceLocation().getFQDNHostname(),
				execution.getAssignedResourceLocation().getResourceID());
		}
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

	public boolean isTotalBad() {
		return totalBad;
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
		return timestamp == blackNode.timestamp
			&& totalBad == blackNode.totalBad
			&& hostName.equals(blackNode.hostName)
			&& Objects.equals(containerId, blackNode.containerId);
	}

	@Override
	public int hashCode() {
		return Objects.hash(hostName, containerId, timestamp, totalBad);
	}

	@Override
	public String toString() {
		return "BlackNode{" +
			"hostName='" + hostName + '\'' +
			", containerId=" + containerId +
			", timestamp=" + timestamp +
			", totalBad=" + totalBad +
			'}';
	}
}
