package org.apache.flink.metrics.kafkagateway.info.dimension;

import org.apache.flink.runtime.metrics.scope.ScopeFormat;

import java.util.Map;
import java.util.Objects;

public class JobManagerJobDimension extends JobManagerDimension {
    private String jobId;
    private String jobName;

    public JobManagerJobDimension(Map<String, String> groupVariables, BaseDimension baseDimension) {
        super(groupVariables, baseDimension);
        this.jobId = groupVariables.get(ScopeFormat.SCOPE_JOB_ID);
        this.jobName = groupVariables.get(ScopeFormat.SCOPE_JOB_NAME);
    }

	public String getJobId() {
		return jobId;
	}

	public void setJobId(String jobId) {
		this.jobId = jobId;
	}

	public String getJobName() {
		return jobName;
	}

	public void setJobName(String jobName) {
		this.jobName = jobName;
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
        JobManagerJobDimension that = (JobManagerJobDimension) o;
        return Objects.equals(jobId, that.jobId) && Objects.equals(jobName, that.jobName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), jobId, jobName);
    }

    @Override
    public String toString() {
        return "JobManagerJobDimension{"
                + "jobId='"
                + jobId
                + '\''
                + ", jobName='"
                + jobName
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
                + ", host='"
                + getHost()
                + '\''
                + '}';
    }
}
