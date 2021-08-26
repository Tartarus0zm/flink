package org.apache.flink.runtime.taskmanager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Exception messages used for adding a node to blacklist.
 */
public class TaskManagerExceptionMessages {
	// TODO normalize the message for all failing exceptions and handle them for better scheduler.
	static final Logger LOG = LoggerFactory.getLogger(TaskManagerExceptionMessages.class);

	// TransportException related.
	public static final String TASKMANAGER_LOST_MESSAGE2 = "Lost connection to task manager";
	public static final String TASKMANAGER_CLOSED_MESSAGE = "Connection unexpectedly closed by remote task manager";

	public static final String HEARTBEAT_TIMEOUT_MESSAGE = "Heartbeat of TaskManager with id";

	public static final String SERVER_PING_FAIL_MESSAGE = "Fail to ping server";

	// No use in both 1.6.2 and 1.10.0
	public static final String TASKMANAGER_LOST_MESSAGE3 = "Connection timed out";
	public static final String SLOT_LOST_MESSAGE = "The assigned slot";

	// No use in 1.10.0 and 1.6.2 but 1.4.2
	public static final String TASKMANAGER_LOST_MESSAGE1 = "TaskManager was lost/killed";

	public static String getHostnameFromExecptionMessage(String message) {
		String hostname = null;

		if (message != null
			&& (message.contains(TASKMANAGER_LOST_MESSAGE2)
				|| message.contains(TASKMANAGER_CLOSED_MESSAGE)
				|| message.contains(SERVER_PING_FAIL_MESSAGE))) {
			try {
				hostname = message.substring(message.indexOf("\'") + 1, message.lastIndexOf("/"));
			} catch (Exception e) {
				LOG.warn("Fail to extract hostname for blacklist. " +
					"It is not the root cause for job failure and ignore it.", e);
			}
		}

		return hostname;
	}
}
