package org.apache.flink.yarn;

import org.apache.flink.annotation.VisibleForTesting;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Map;

/**
 * Yarn utils.
 */
public class YarnUtils {
	private static final Logger LOG = LoggerFactory.getLogger(YarnUtils.class);

	private static final String YARN_BLACKLIST_URL = "/ws/v1/cluster/get-nodes-blacklist";
	private static final String SLAVE_RM_INDICATOR = "This is standby RM";

	public static boolean isYarnBlackNode(String hostName, YarnConfiguration yarnConfig, long timeout) {
		String blacklist = getBlacklist(yarnConfig);
		LOG.debug("Yarn blacklist are {}", blacklist);
		return isBlackNode(hostName, blacklist, System.currentTimeMillis(), timeout);
	}

	@VisibleForTesting
	static boolean isBlackNode(String hostName, String blacklist, long curTime, long timeout) {
		if (blacklist == null) {
			return false;
		}

		JsonObject jsonObject = new JsonParser().parse(blacklist).getAsJsonObject();
		for (Map.Entry<String, JsonElement> entry : jsonObject.entrySet()) {
			for (JsonElement element: entry.getValue().getAsJsonArray()) {
				JsonObject node = element.getAsJsonObject();
				if (node.get("nodeId") != null && node.get("nodeId").getAsString().contains(hostName)) {
					SimpleDateFormat f = new SimpleDateFormat("yyyy-HH-dd HH:mm:ss");

					if (node.get("blackTime") != null) {
						try {
							Date d = f.parse(node.get("blackTime").getAsString());
							return curTime - d.getTime() <= timeout;
						} catch (ParseException e) {
							LOG.warn("Fail to parse {}", node.get("blackTime"), e);
						}
					}
				}
			}
		}

		return false;
	}

	public static String getBlacklist(YarnConfiguration yarnConfig) {
		String rm1 = yarnConfig.get("yarn.resourcemanager.webapp.address.rm1");
		String rm2 = yarnConfig.get("yarn.resourcemanager.webapp.address.rm2");
		LOG.info("rm1 is {}, rm2 is {}", rm1, rm2);

		String blacklist = getBlacklistFromRm(rm1);
		return (blacklist != null) ? blacklist : getBlacklistFromRm(rm2);
	}

	private static String getBlacklistFromRm(String rm) {
		if (StringUtils.isEmpty(rm)) {
			LOG.warn("Empty rm address {}", rm);
			return null;
		}
		String result = getFromUrl("http://" + rm + YARN_BLACKLIST_URL);
		return (result != null && !result.contains(SLAVE_RM_INDICATOR)) ? result : null;
	}

	private static String getFromUrl(String url) {
		try {
			URL urlForGetRequest = new URL(url);
			String readLine;
			HttpURLConnection conection = (HttpURLConnection) urlForGetRequest.openConnection();
			conection.setRequestMethod("GET");
			int responseCode = conection.getResponseCode();
			if (responseCode == HttpURLConnection.HTTP_OK) {
				BufferedReader in = new BufferedReader(
					new InputStreamReader(conection.getInputStream()));
				StringBuffer response = new StringBuffer();
				while ((readLine = in.readLine()) != null) {
					response.append(readLine);
				}
				in.close();
				LOG.info("Get response {}", response);
				return response.toString();
			} else {
				LOG.warn("Fail to get response from url {}, responseCode is {}", url, responseCode);
				return null;
			}
		} catch (IOException e) {
			LOG.error("Fail to get from {}", url, e);
		}
		return null;
	}
}
