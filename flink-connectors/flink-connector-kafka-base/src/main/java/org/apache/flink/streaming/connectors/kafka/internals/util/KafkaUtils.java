package org.apache.flink.streaming.connectors.kafka.internals.util;

import com.kuaishou.keycenter.KeyCenter;
import com.kuaishou.keycenter.security.KeyExchangeEncryptor;
import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.KafkaOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumerBase;
import org.apache.flink.streaming.connectors.kafka.config.KafkaConnectorConfig;
import org.apache.flink.streaming.connectors.kafka.internals.authorization.AuthorizationResult;
import org.apache.flink.util.HttpUtil;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.apache.flink.streaming.connectors.kafka.internals.authorization.KafkaAuthorizationConstants.AUTHTYPE;
import static org.apache.flink.streaming.connectors.kafka.internals.authorization.KafkaAuthorizationConstants.GROUPID;
import static org.apache.flink.streaming.connectors.kafka.internals.authorization.KafkaAuthorizationConstants.PRINCIPAL;
import static org.apache.flink.streaming.connectors.kafka.internals.authorization.KafkaAuthorizationConstants.REALUSER;
import static org.apache.flink.streaming.connectors.kafka.internals.authorization.KafkaAuthorizationConstants.TOKEN_GENERATOR;
import static org.apache.flink.streaming.connectors.kafka.internals.util.HttpUtil.GET_KAFKA_TOPIC_CLUSTER_BY_BROKERS_API;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Kwai kafka related.
 */
@Internal
public class KafkaUtils {

	private static final Logger LOG = LoggerFactory.getLogger(KafkaUtils.class);

	public static final String UNKNOWN = "unknown";
	public static final String KWAI_KAFKA_TOPIC_CLUSTER = "kwai.kafka.topic.cluster";
	public static final String DELIMITER = ":";
	public static final String COMMA = ",";
	public static final String BOOTSTRAP_SERVERS = "bootstrap.servers";
	private static final String UNAVAILABLE_BOOTSTRAPS = "UnavailableBootstraps";
	private static final String BOOTSTRAPS_PATH = "/home/flink/software/flink_qingteng_runner/conf/kafka_bootstraps.txt";

	private KafkaUtils() {}

	public static String getKafkaClusterResult(String brokerList, String jobDomain) throws Exception {
		checkNotNull(brokerList);

		String cluster = "";
		if (StringUtils.isEmpty(jobDomain)) {
			LOG.warn("getKafkaClusterResult got illegal domain:{}", jobDomain);
			return cluster;
		}
		String payload = "brokers=" + brokerList;
		String response = HttpUtil.qingtengHttpGet(jobDomain , GET_KAFKA_TOPIC_CLUSTER_BY_BROKERS_API + payload);
		return JsonUtil.parseKafkaClusterResult(response);
	}

	private static String updateAndGetCluster(Configuration conf, Properties properties, String jobDomain) {
		if (!properties.containsKey(KWAI_KAFKA_TOPIC_CLUSTER)) {
			String brokers = properties.getProperty(BOOTSTRAP_SERVERS);
			if (conf.getBoolean(KafkaConnectorConfig.CONNECTOR_CALL_QINGTENG_KAFKA_REST) && brokers != null) {
				properties.setProperty(KWAI_KAFKA_TOPIC_CLUSTER, getTopicCluster(brokers, jobDomain));
			} else {
				LOG.warn("Set cluster to {} because the config disable calling qingteng or brokers are null", UNKNOWN);
				properties.setProperty(KWAI_KAFKA_TOPIC_CLUSTER, UNKNOWN);
			}
		}

		return properties.getProperty(KWAI_KAFKA_TOPIC_CLUSTER);
	}

	private static String getTopicCluster(String brokerList, String jobDomain) {
		String cluster = null;
		try {
			cluster = getKafkaClusterResult(brokerList, jobDomain);
		} catch (Exception e) {
			LOG.warn("Fail to get kafka topic's cluster with brokers {}", brokerList, e);
		}
		return StringUtils.isNotEmpty(cluster)
			? cluster : UNKNOWN;
	}

	private static String getBrokers(Configuration conf, String clusterName) {
		try {
			return getRestBrokers(conf, clusterName);
		} catch (Exception e) {
			e.printStackTrace();
		}
		return getStaticBrokers(clusterName);
	}

	private static String getRestBrokers(Configuration conf, String clusterName) {
		String domain = conf.get(RestOptions.JOB_RUNNTIME_DOMAIN);
		// TODO: unify the visit to connector.call.qingteng-kafka-rest
		if (!conf.getBoolean(KafkaConnectorConfig.CONNECTOR_CALL_QINGTENG_KAFKA_REST)) {
			throw new RuntimeException("Unable to get " + clusterName + "'s brokers " +
				"because connector.call.qingteng-kafka-rest is false");
		}

		String result;
		try {
			result = HttpUtil.qingtengHttpGet(domain, HttpUtil.QINGTENG_GET_BOOTSTRAPS + "?cluster=" + clusterName);
		} catch (Exception e) {
			throw new RuntimeException("Fail to get brokers for kafka cluster " + clusterName, e);
		}

		JsonObject response = new JsonParser().parse(result).getAsJsonObject();
		if (response.get("code").getAsInt() == 0
			&& response.get("data") != null
			&& response.get("data").getAsJsonObject().get("bootstrap") != null) {
				return response.get("data").getAsJsonObject().get("bootstrap").getAsString();
		} else {
			throw new RuntimeException("Fail to get brokers for kafka cluster " + clusterName);
		}
	}

	// The file line's pattern is "|cluster | bootstraps |"
	public static String getStaticBrokers(String cluster) {
		try {
			List<String> allLines = Files.readAllLines(Paths.get(BOOTSTRAPS_PATH));
			for (String line : allLines) {
				String[] kv = line.split("\\|");
				if (kv.length >= 3 && cluster.equals(kv[1].trim())) {
					return kv[2].trim();
				}
			}
		} catch (IOException e) {
			e.printStackTrace();
		}

		LOG.error("Can not find bootstraps for cluster {} from local file {}.", cluster, BOOTSTRAPS_PATH);
		return UNAVAILABLE_BOOTSTRAPS;
	}

	public static List<String> updateConfig(Configuration conf, Properties properties, List<String> originalTopics) {
		String domain = conf.get(RestOptions.JOB_RUNNTIME_DOMAIN);
		String originalCluster = updateAndGetCluster(conf, properties, domain);
		String identifier = originalCluster + COMMA + String.join(COMMA, originalTopics);

		List<String> newTopics = null;
		String suffix = getKafkaGroupSuffix(conf, originalCluster, originalTopics);
		if (suffix != null) {
			newTopics = updateClusterAndTopics(conf, properties, identifier, suffix);
			updateProperties(conf, properties, identifier, suffix);
		} else {
			LOG.warn("For {}, it doesn't belong to any identifier group and no need to update anything", identifier);
		}

		return newTopics == null ? originalTopics : newTopics;
	}

	// The default identifier group is final.kafka.identifier unless it is set by user.
	// In this case, the unmatched suffix will return null.
	// The intention for this is to support configs for all topics without specifying identifier.
	private static String getKafkaGroupSuffix(Configuration conf, String originalCluster, List<String> originalTopics) {
		String suffix = null;
		Map<String, String> configMap = conf.toMap();
		for (Map.Entry<String, String> entry: configMap.entrySet()) {
			if (entry.getKey().startsWith(KafkaOptions.KAFKA_IDENTIFIER.key())
				&& isClusterAndTopicsSame(entry.getValue(), originalCluster, originalTopics)) {
				if (entry.getKey().trim().equals(KafkaOptions.KAFKA_IDENTIFIER.key())) {
					suffix = "";
				} else {
					String[] keyData = entry.getKey().split("\\.");
					String index = keyData[keyData.length - 1].trim();
					checkArgument(StringUtils.isNumeric(index), "The suffix should be a number.");
					suffix = "." + index;
				}
				break;
			}
		}

		if (suffix == null && !configMap.containsKey(KafkaOptions.KAFKA_IDENTIFIER.key())) {
			suffix = "";
		}
		return suffix;
	}

	private static boolean isClusterAndTopicsSame(String config, String originalCluster, List<String> originalTopics) {
		String[] values = config.split(COMMA);
		if (values.length != 1 + originalCluster.length() || !values[0].trim().equals(originalCluster)) {
			return false;
		} else {
			for (int index = 1; index < values.length; ++index) {
				if (!originalTopics.contains(values[index].trim())) {
					return false;
				}
			}
			return true;
		}
	}

	private static List<String> updateClusterAndTopics(Configuration conf, Properties properties,
													String identifier, String suffix) {
		List<String> newTopics = null;
		String configData = conf.toMap().get(KafkaOptions.KAFKA_CLUSTER_TOPIC.key() + suffix);
		if (configData != null) {
			if (suffix.equals("")) {
				LOG.warn("For cluster and topics update to {}, it is suggested to add suffix index after key " +
					"to avoid update all", configData);
			}

			String[] configValues = configData.split(",");
			if (configValues.length < 2) {
				throw new IllegalArgumentException("The length of cluster and topics must be more than one.");
			}

			String newCluster = configValues[0].trim();
			if (!identifier.split(",")[0].equals(newCluster)) {
				properties.setProperty(BOOTSTRAP_SERVERS, getBrokers(conf, newCluster));
				properties.setProperty(KWAI_KAFKA_TOPIC_CLUSTER, newCluster);
			}

			newTopics = new ArrayList<>();
			for (int index = 1; index < configValues.length; ++index) {
				newTopics.add(configValues[index].trim());
			}
			LOG.info("Forcibly override {} to {}", identifier, configData);
		}

		return newTopics;
	}

	private static void updateProperties(Configuration conf, Properties properties, String identifier, String suffix) {
		String configData = conf.toMap().get(KafkaOptions.KAFKA_PROPERTIES.key() + suffix);
		if (configData != null) {
			Arrays.stream(configData.split(",")).forEach(property -> {
				String[] data = property.split(":");
				if (data.length < 2) {
					throw new IllegalArgumentException("The kafka property {} is not like key:value" + property);
				}
				LOG.info("Forcibly override kafka property to {} for {}", property, identifier);
				properties.put(data[0].trim(), data[1].trim());
			});
		}
	}

	public static void initKafkaAuthProperties(Properties properties) {
		try {
			String principal = System.getenv(PRINCIPAL);
			String realUser = System.getenv(REALUSER);
			String groupId = System.getenv(GROUPID);
			String authType = System.getenv(AUTHTYPE);
			LOG.info("initKafkaAuthProperties principal:{}, realUser:{}, groupId:{}, authType:{}", principal, realUser, groupId, authType);
			if (StringUtils.isEmpty(principal) || StringUtils.isEmpty(realUser) || StringUtils.isEmpty(groupId) || StringUtils.isEmpty(authType)) {
				LOG.warn("principal or realUser or groupId or authType is empty.");
			}

			properties.setProperty(PRINCIPAL, principal);
			properties.setProperty(REALUSER, realUser);
			properties.setProperty(GROUPID, groupId);
			properties.setProperty(AUTHTYPE, authType);
			properties.setProperty(TOKEN_GENERATOR, "org.apache.flink.streaming.connectors.kafka.KafkaAuthTokenGenerator");
		} catch (Exception e) {
			LOG.warn("KafkaUtils initKafkaAuthProperties got Exception", e);
		}
	}

	public static Map<String, KeyExchangeEncryptor> getTopicEncryptor(Properties properties, String topics) throws Exception {
		Configuration conf = GlobalConfiguration.getConfiguration();
		String cluster = updateAndGetCluster(conf, properties, conf.get(RestOptions.JOB_RUNNTIME_DOMAIN));
		return getTopicEncryptor(cluster, topics, conf.getString(KafkaConnectorConfig.KWAI_AUTH_TYPE));
	}

	public static Map<String, KeyExchangeEncryptor> getTopicEncryptor(String cluster, String topics, String authType)
		throws Exception {
		checkNotNull(topics);

		String owners = checkAppAuthorizationAndOwners();
		String groupId = checkAppAuthorizationAndGroupId();

		if (StringUtils.isEmpty(cluster)) {
			throw new RuntimeException("Get Kafka cluster from QingTeng failed.");
		}

		Map<String, KeyExchangeEncryptor> decryptors = new HashMap<>();
		List<AuthorizationResult> authorizationResults =
			getAuthorizationResult(cluster, topics, owners, groupId, authType, "");

		if (authorizationResults.isEmpty()) {
			throw new RuntimeException("Authorization results are empty.");
		}

		String keyCenterUrl = HttpUtil.getKeyCenterUrl();
		for (AuthorizationResult authorizationResult : authorizationResults) {
			KeyExchangeEncryptor encryptor = KeyExchangeEncryptor.newBuilder()
				.setGatewayUrl(keyCenterUrl)
				.setKeyName(authorizationResult.getKeyName())
				.setSecurityToken(authorizationResult.getToken())
				.setEnv(KeyCenter.SecretData.Env.ONLINE)
				.build();
			decryptors.put(authorizationResult.getTopic(), encryptor);
		}
		return decryptors;
	}

	private static String checkAppAuthorizationAndOwners() {
		String appAuthorization = System.getenv(FlinkKafkaConsumerBase.ENV_KUAISHOU_FLINK_QINGTENG_TOKEN);
		if (!Boolean.parseBoolean(appAuthorization)) {
			throw new RuntimeException("Yarn didn't give the authorization to the Flink App. " +
				"Please go to check whether has a correct QingTeng Token.");
		}

		String owners = System.getenv(FlinkKafkaConsumerBase.ENV_KUAISHOU_FLINK_APP_OWNERS);
		if (owners == null || owners.isEmpty()) {
			throw new RuntimeException("Don't have Flink App owners.");
		}

		return owners;
	}

	private static String checkAppAuthorizationAndGroupId() {
		String appAuthorization = System.getenv(FlinkKafkaConsumerBase.ENV_KUAISHOU_FLINK_QINGTENG_TOKEN);
		if (!Boolean.parseBoolean(appAuthorization)) {
			throw new RuntimeException("Yarn didn't give the authorization to the Flink App. " +
				"Please go to check whether has a correct QingTeng Token.");
		}

		String groupId = System.getenv(FlinkKafkaConsumerBase.ENV_KUAISHOU_FLINK_APP_GROUP);
		if (groupId == null || groupId.isEmpty()) {
			throw new RuntimeException("Don't have Flink App owner's groupId.");
		}
		return groupId;
	}

	private static List<AuthorizationResult> getAuthorizationResult(
		String cluster, String topics, String owners, String groupId, String authType, String secretKey) throws Exception {
		List<JsonObject> resourcesArray = new ArrayList<>();
		for (String topic : topics.split(",")) {
			resourcesArray.add(org.apache.flink.streaming.util.JsonUtil.createResourceUrnJson(cluster, topic));
		}

		String payload = org.apache.flink.streaming.util.JsonUtil.createPayloadJson(
			owners, secretKey, groupId, authType, resourcesArray);
		String authorizationCenterUrl = HttpUtil.getAuthorizationCenterUlr();

		LOG.info(
			"Fetcher getAuthorizationResult, authorizationCenterUrl:{}, request:{}",
			authorizationCenterUrl,
			payload);
		String response = HttpUtil.sendPost(authorizationCenterUrl, payload);
		LOG.info("Fetcher getAuthorizationResult, response:{}", response);

		return AuthorizationResult.parseAuthorizationResult(owners, groupId, authType, response);
	}
}
