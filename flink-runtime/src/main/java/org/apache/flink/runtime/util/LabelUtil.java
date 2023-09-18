package org.apache.flink.runtime.util;

import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;

public class LabelUtil {
	private static final Logger LOG = LoggerFactory.getLogger(LabelUtil.class);

	public static final String USER_HDFS_JARS = "userHdfsJars";

	// TODO: Support param to control the matching strategy.
	//  Currently, return true only if the actual label is empty or equals to the required label for all the keys.
	public static boolean isMatch(ResourceProfile actual, ResourceProfile required) {
		Map<String, String> actualLabels = actual.getTaskManagerLabels();
		Map<String, String> requiredLabels = required.getTaskManagerLabels();

		boolean match = true;
		for (Map.Entry<String, String> entry: requiredLabels.entrySet()) {
			String requiredKey = entry.getKey();
			String requiredValue = entry.getValue();

			if (USER_HDFS_JARS.equals(requiredKey) && !requiredValue.equals(actualLabels.getOrDefault(requiredKey, requiredValue))) {
				match = false;
				break;
			}
		}

		LOG.info("For ResourceProfile matching, actual labels: {}, required labels: {}, isMatching: {}",
			Collections.singletonList(actualLabels), Collections.singletonList(requiredLabels), match);
		return match;
	}
}
