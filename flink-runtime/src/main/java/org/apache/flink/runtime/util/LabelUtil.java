package org.apache.flink.runtime.util;

import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.util.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class LabelUtil {
	private static final Logger LOG = LoggerFactory.getLogger(LabelUtil.class);

	public static final String ROLE = "role";
	public static final String JOB_MANAGER = "jobManager";
	public static final String TASK_MANAGER = "taskManager";

	public static final String USER_HDFS_JARS = "userHdfsJars";

	public static final String REUSE_TASK_MANAGER_IN_RESTART = "reuseTaskManagerInRestart";
	public static final String TASKS_DEPLOYED_IN_TASK_MANAGER = "tasksDeployedInTaskManager";

	// TODO: Support param to control the matching strategy.
	//  Currently, return true only if the actual label is empty or equals to the required label for all the keys.
	public static boolean isMatch(ResourceProfile actual, ResourceProfile required) {
		Map<String, String> actualLabels = actual.getTaskManagerLabels();
		Map<String, String> requiredLabels = required.getTaskManagerLabels();

		if (!TASK_MANAGER.equals(actualLabels.get(ROLE))) {
			return true;
		}

		boolean match = true;

		// The actual and the required may be the same object in master.
		for (Map.Entry<String, String> entry : requiredLabels.entrySet()) {
			String requiredKey = entry.getKey();
			String requiredValue = entry.getValue();

			if (USER_HDFS_JARS.equals(requiredKey) && !requiredValue.equals(actualLabels.getOrDefault(requiredKey, requiredValue))) {
				match = false;
				break;
			}

			if (REUSE_TASK_MANAGER_IN_RESTART.equals(requiredKey)
				&& actualLabels.containsKey(TASKS_DEPLOYED_IN_TASK_MANAGER)) {
				match = false;
				break;
			}
		}

		LOG.info("For ResourceProfile matching, actual labels: {}, required labels: {}, isMatching: {}",
			Collections.singletonList(actualLabels), Collections.singletonList(requiredLabels), match);
		return match;
	}

	public static String getFileNamesByOrder(List<String> filePaths) {
		return filePaths == null ? ""
			: filePaths.stream().map(path -> new File(path).getName()).sorted().collect(Collectors.joining(","));
	}

	public static String getFileNamesByOrder(String filePaths) {
		return StringUtils.isNullOrWhitespaceOnly(filePaths) ? ""
			: Arrays.stream(filePaths.split(",")).map(path -> new File(path).getName()).sorted().collect(Collectors.joining(","));
	}
}
