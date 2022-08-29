package org.apache.flink.runtime;

import org.apache.flink.configuration.ConfigKeys;
import org.apache.flink.util.StringUtils;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.yarn.conf.YarnConfiguration;

import java.io.Serializable;

import static org.apache.flink.configuration.ConfigConstants.KWAI_FLINK_CLIENT_HADOOP_CONFIG_FILE_NAME;

/**
 * Include job failure info and checkpoint failure info which need to be sent to kafka topic for future analysis.
 */
public class JobExceptionInfo implements Serializable {
	private final String cluster;
	private final String queue;
	private final String appName;
	private final String appId;
	private final String job_id; // Same with metric name

	private String host;
	private String taskmanagerId;
	// The first failed task. If the remote taskmanager is lost, then host and taskmanagerId will be its.
	private String failedTask;
	private String jobException;

	private long checkpointId;
	private String checkpointFailureReason;
	private String checkpointException;

	public JobExceptionInfo(String jobId) {
		// The cluster is like flink_lt, zey-realtime, pg-realtime and so on.
		this.cluster = new YarnConfiguration().get("yarn.resourcemanager.cluster-id");
		this.queue = getOrDefault(ConfigKeys.ENV_KUAISHOU_YARN_QUEUE);
		this.appName = getOrDefault(ConfigKeys.ENV_KUAISHOU_APP_NAME);
		this.appId = getOrDefault(ConfigKeys.KUAISHOU_APPID);
		this.job_id = jobId;
	}

	private String getOrDefault(String key) {
		return System.getenv().getOrDefault(key, "");
	}

	public void resetJobInfo(String host, String taskmanagerId, String taskNameWithSubtask, String jobException,
							 long checkpointId, String checkpointFailureReason, String checkpointException) {
		this.host = host;
		this.taskmanagerId = taskmanagerId;
		this.failedTask = taskNameWithSubtask;
		this.jobException = jobException;
		this.checkpointId = checkpointId;
		this.checkpointFailureReason = checkpointFailureReason;
		this.checkpointException = checkpointException;
	}
}
