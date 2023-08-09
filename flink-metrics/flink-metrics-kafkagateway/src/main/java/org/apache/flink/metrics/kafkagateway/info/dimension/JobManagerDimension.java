package org.apache.flink.metrics.kafkagateway.info.dimension;

import org.apache.flink.runtime.metrics.scope.ScopeFormat;

import java.util.Map;
import java.util.Objects;

public class JobManagerDimension extends BaseDimension {

    private String host;
    private String role;

    public JobManagerDimension(Map<String, String> groupVariables, BaseDimension baseDimension) {
        super(baseDimension);
        this.host = groupVariables.get(ScopeFormat.SCOPE_HOST);
        this.role = "jobmanager";
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public String getRole() {
        return role;
    }

    public void setRole(String role) {
        this.role = role;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (!super.equals(o)) {
            return false;
        }
        JobManagerDimension that = (JobManagerDimension) o;
        return Objects.equals(host, that.host) && Objects.equals(role, that.role);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), host, role);
    }

    @Override
    public String toString() {
        return "JobManagerDimension{"
                + "host='"
                + host
                + '\''
                + ", role='"
                + role
                + '\''
                + ", appName='"
                + getAppName()
                + '\''
                + ", appId='"
                + getAppId()
                + '\''
                + ", queue='"
                + getQueue()
                + '\''
                + ", cluster='"
                + getCluster()
                + '\''
                + ", containerId='"
                + getContainerId()
                + '\''
                + ", hostname='"
                + getHostname()
                + '\''
                + ", role='"
                + getRole()
                + '\''
                + '}';
    }
}
