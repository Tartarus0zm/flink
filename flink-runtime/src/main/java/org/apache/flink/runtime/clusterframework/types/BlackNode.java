package org.apache.flink.runtime.clusterframework.types;

import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.io.network.netty.exception.TransportException;
import org.apache.flink.util.ExceptionUtils;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import javax.annotation.Nonnull;

/**
 * An event shows a black node.
 */
public class BlackNode implements Serializable {
	private static final long serialVersionUID = 7427692392527684425L;

	@Nonnull
	private final String hostName;
	private final ResourceID containerId;
	private final long timestamp;
	private Throwable originalThrowable;

	// If true, add host to blacklist and kill all the containers on it.
	private final boolean totalBad;

	public BlackNode(@Nonnull String hostName, ResourceID containerId, Throwable originalThrowable) {
		this.hostName = hostName;
		this.containerId = containerId;
		this.timestamp = System.currentTimeMillis();
		this.totalBad = false;
		this.originalThrowable = originalThrowable;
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

    public static List<BlackNode> extractBlackNode(Execution execution, Throwable throwable) {
        Optional<TransportException> transportException =
                ExceptionUtils.findThrowable(throwable, TransportException.class);
        return transportException
                .map(
                        e ->
                                Arrays.asList(
                                        BlackNode.getConnectNode(e),
                                        getCurrentNode(execution, throwable)))
                .orElseGet(() -> Collections.singletonList(getCurrentNode(execution, throwable)));
    }

	public static BlackNode extract(Execution execution, Throwable throwable) {
		Optional<TransportException> transportException = ExceptionUtils.findThrowable(throwable, TransportException.class);
		return transportException.isPresent() ? getConnectNode(transportException.get())
			: getCurrentNode(execution, throwable);
	}

	private static BlackNode getConnectNode(TransportException transportException) {
		try {
			// The addressStr is like hostName/ip:port
			String addressStr = transportException.getAddress().toString();
			return new BlackNode(addressStr.substring(0, addressStr.indexOf("/")), transportException.getResourceID(),
				transportException);
		} catch (Exception e) {
			return null;
		}
	}

	private static BlackNode getCurrentNode(Execution execution, Throwable throwable) {
		if (execution == null
			|| execution.getAssignedResourceLocation() == null
			|| execution.getAssignedResourceLocation().getFQDNHostname() == null) {
			return null;
		} else {
			return new BlackNode(execution.getAssignedResourceLocation().getFQDNHostname(),
				execution.getAssignedResourceLocation().getResourceID(), throwable);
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

	public Throwable getOriginalThrowable() {
		return originalThrowable;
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
