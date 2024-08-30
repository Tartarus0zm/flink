package org.apache.flink.streaming.util;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * JsonUtil used for creating or parsing json.
 */
public class JsonUtil {

	private static final Logger LOG = LoggerFactory.getLogger(JsonUtil.class);

	public static String createPayloadJson(String owners, String secretKey, String groupId, String authType, List<JsonObject> resources) throws Exception {
		checkNotNull(owners);
		checkNotNull(secretKey);
		checkNotNull(groupId);
		checkNotNull(authType);
		checkNotNull(resources);

		if (owners.isEmpty() || resources.size() <= 0) {
			return null;
		}

		return new Gson().toJson(new AuthorizationPayload(Arrays.asList(owners.split(",")), secretKey, groupId, authType, resources));
	}

	public static JsonObject createResourceUrnJson(String cluster, String topic) {
		checkNotNull(cluster);
		checkNotNull(topic);

		JsonObject jsonObject = new JsonObject();
		jsonObject.addProperty("resourceUrn", "ks:kafka/topic:" + cluster + "/" + topic);
		jsonObject.addProperty("action", "READ");

		return jsonObject;
	}

	/**
	 * @param response {"code":0,"data":{"cluster":"bjlt-reco1","topic":"joint_reco_log","kpartition":2400,"replica":2,
	 * 	"messagescnt":134426,"bytesin":9743303828,"bytesout":288933329538,"produceqps":134424,"consumerqps":0,
	 * 	"kdate":"2020-07-27 20:41:42","kconf":"kuaishou","region":"[{\"region\":\"HB1\",\"az\":\"YZ,ZW\"}]"}}.
	 */
	public static int parseKafkaClusterTopicPartitionsResult(String response) {
		int partitions = -1;
		if (StringUtils.isEmpty(response)) {
			return partitions;
		}

		JsonObject rawJsonObject = new JsonParser()
				.parse(response)
				.getAsJsonObject();
		int resultCode = rawJsonObject.has("code") ?
				rawJsonObject.get("code").getAsInt() : 1;
		if (resultCode == 0 && rawJsonObject.has("data")) {
			JsonObject data = rawJsonObject.get("data")
					.getAsJsonObject();
			partitions = data.has("kpartition") ?
					data.get("kpartition").getAsInt() : -1;
		}

		return partitions;
	}

	private static class AuthorizationPayload {
		private List<String> userNames;
		private String secretKey;
		private String groupId;
		private String authType;
		private List<JsonObject> resources;
		AuthorizationPayload(List<String> userNames, String secretKey, String groupId, String authType, List<JsonObject> resources) {
			this.userNames = userNames;
			this.secretKey = secretKey;
			this.groupId = groupId;
			this.authType = authType;
			this.resources = resources;
		}
	}
}
