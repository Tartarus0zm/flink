package org.apache.flink.runtime.util;


import com.google.gson.Gson;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * JsonUtil used for creating or parsing json.
 */
public class JsonUtil {

	private static final Logger LOG = LoggerFactory.getLogger(JsonUtil.class);

	public static Map<String, Double> parseTaskIdAndSubtaskIndexToCpuMapping(String response) {
		Map<String, Double> result = new HashMap<>();
		if (StringUtils.isEmpty(response)) {
			return result;
		}

		try {
			result = new Gson().fromJson(response, Map.class);
		} catch (Throwable t) {
			LOG.warn("parseTaskIdAndSubtaskIndexToCpuMapping got Exception", t);
		}

		return result;
	}

	private JsonUtil() {}
}
