/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.kafka.util;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.KwaiKafkaOptions;
import org.apache.flink.configuration.KwaiOptions;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.connector.kafka.source.enumerator.KafkaSourceEnumerator;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumerBase;
import org.apache.flink.streaming.connectors.kafka.internals.authorization.AuthorizationResult;
import org.apache.flink.util.HttpUtils;
import org.apache.flink.util.KwaiConstants;
import org.apache.flink.util.KwaiJsonUtils;
import org.apache.flink.util.PropertiesUtil;

import org.apache.flink.shaded.gson.com.google.gson.JsonObject;

import com.kuaishou.keycenter.KeyCenter;
import com.kuaishou.keycenter.security.KeyExchangeEncryptor;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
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

import static org.apache.flink.util.KwaiConstants.AUTHTYPE;
import static org.apache.flink.util.KwaiConstants.GROUPID;
import static org.apache.flink.util.KwaiConstants.PRINCIPAL;
import static org.apache.flink.util.KwaiConstants.REALUSER;
import static org.apache.flink.util.KwaiConstants.TOKEN_GENERATOR;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/** Tools for kwai kafka. */
public class KwaiKafkaUtils {

    private static final Logger LOG = LoggerFactory.getLogger(KwaiKafkaUtils.class);

    public static List<String> updateConfig(
            Configuration conf, Properties properties, List<String> originalTopics) {
        String domain = conf.get(KwaiOptions.JOB_RUNNTIME_DOMAIN);
        String originalCluster = updateAndGetCluster(conf, properties, domain);
        String identifier =
                originalCluster
                        + KwaiConstants.COMMA
                        + String.join(KwaiConstants.COMMA, originalTopics);

        List<String> newTopics = null;
        String suffix = getKafkaGroupSuffix(conf, originalCluster, originalTopics);
        if (suffix != null) {
            newTopics = updateClusterAndTopics(domain, conf, properties, identifier, suffix);
            updateProperties(conf, properties, identifier, suffix);
        } else {
            LOG.warn(
                    "For {}, it doesn't belong to any identifier group and no need to update anything",
                    identifier);
        }

        return newTopics == null ? originalTopics : newTopics;
    }

    private static String updateAndGetCluster(
            Configuration conf, Properties properties, String jobDomain) {
        if (!properties.containsKey(KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER)) {
            String brokers = properties.getProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG);
            if (conf.getBoolean(KwaiKafkaOptions.CONNECTOR_CALL_QINGTENG_KAFKA_REST)
                    && brokers != null) {
                properties.setProperty(
                        KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER,
                        getTopicCluster(brokers, jobDomain, conf));
            } else {
                LOG.warn(
                        "Set cluster to {} because the config disable calling qingteng or brokers are null",
                        KwaiConstants.UNKNOWN);
                properties.setProperty(
                        KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER, KwaiConstants.UNKNOWN);
            }
        }

        return properties.getProperty(KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER);
    }

    private static String getTopicCluster(
            String brokerList, String jobDomain, Configuration flinkConfig) {
        String cluster = null;
        try {
            cluster = getKafkaClusterResult(brokerList, jobDomain, flinkConfig);
        } catch (Exception e) {
            LOG.warn("Fail to get kafka topic's cluster with brokers {}", brokerList, e);
        }
        return StringUtils.isNotEmpty(cluster) ? cluster : KwaiConstants.UNKNOWN;
    }

    public static String getKafkaClusterResult(
            String brokerList, String jobDomain, Configuration flinkConfig) throws Exception {
        checkNotNull(brokerList);
        String cluster = "";
        if (StringUtils.isEmpty(jobDomain)) {
            LOG.warn("getKafkaClusterResult got illegal domain:{}", jobDomain);
            return cluster;
        }
        String payload = "brokers=" + brokerList;
        String response =
                HttpUtils.sendQingtengHttpGet(
                        jobDomain,
                        flinkConfig,
                        KwaiConstants.GET_KAFKA_TOPIC_CLUSTER_BY_BROKERS_API + payload);
        return KwaiJsonUtils.parseJsonAndGetData(response);
    }

    // The default identifier group is final.kafka.identifier unless it is set by user.
    // In this case, the unmatched suffix will return null.
    // The intention for this is to support configs for all topics without specifying identifier.
    private static String getKafkaGroupSuffix(
            Configuration conf, String originalCluster, List<String> originalTopics) {
        String suffix = null;
        Map<String, String> configMap = conf.toMap();
        for (Map.Entry<String, String> entry : configMap.entrySet()) {
            if (entry.getKey().startsWith(KwaiKafkaOptions.KAFKA_IDENTIFIER.key())
                    && isClusterAndTopicsSame(entry.getValue(), originalCluster, originalTopics)) {
                if (entry.getKey().trim().equals(KwaiKafkaOptions.KAFKA_IDENTIFIER.key())) {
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

        if (suffix == null && !configMap.containsKey(KwaiKafkaOptions.KAFKA_IDENTIFIER.key())) {
            suffix = "";
        }
        return suffix;
    }

    private static List<String> updateClusterAndTopics(
            String domain,
            Configuration conf,
            Properties properties,
            String identifier,
            String suffix) {
        List<String> newTopics = null;
        String configData = conf.toMap().get(KwaiKafkaOptions.KAFKA_CLUSTER_TOPIC.key() + suffix);
        if (configData != null) {
            if (suffix.equals("")) {
                LOG.warn(
                        "For cluster and topics update to {}, it is suggested to add suffix index after key "
                                + "to avoid update all",
                        configData);
            }

            String[] configValues = configData.split(",");
            if (configValues.length < 2) {
                throw new IllegalArgumentException(
                        "The length of cluster and topics must be more than one.");
            }

            String newCluster = configValues[0].trim();
            if (!identifier.split(",")[0].equals(newCluster)) {
                properties.setProperty(
                        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                        getBrokers(domain, conf, newCluster));
                properties.setProperty(KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER, newCluster);
            }

            newTopics = new ArrayList<>();
            for (int index = 1; index < configValues.length; ++index) {
                newTopics.add(configValues[index].trim());
            }
            LOG.info("Forcibly override {} to {}", identifier, configData);
        }

        return newTopics;
    }

    private static void updateProperties(
            Configuration conf, Properties properties, String identifier, String suffix) {
        String configData = conf.toMap().get(KwaiKafkaOptions.KAFKA_PROPERTIES.key() + suffix);
        if (configData != null) {
            Arrays.stream(configData.split(","))
                    .forEach(
                            property -> {
                                String[] data = property.split(":");
                                if (data.length < 2) {
                                    throw new IllegalArgumentException(
                                            "The kafka property {} is not like key:value"
                                                    + property);
                                }
                                LOG.info(
                                        "Forcibly override kafka property to {} for {}",
                                        property,
                                        identifier);
                                properties.put(data[0].trim(), data[1].trim());
                            });
        }
    }

    private static boolean isClusterAndTopicsSame(
            String config, String originalCluster, List<String> originalTopics) {
        String[] values = config.split(KwaiConstants.COMMA);
        if (values.length != 1 + originalCluster.length()
                || !values[0].trim().equals(originalCluster)) {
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

    private static String getBrokers(String domain, Configuration conf, String clusterName) {
        try {
            return getRestBrokers(domain, conf, clusterName);
        } catch (Exception e) {
            LOG.warn(
                    "ignore kwai kafka got broker list from rest fail for cluster: " + clusterName,
                    e);
        }
        return getStaticBrokers(clusterName);
    }

    private static String getRestBrokers(
            String domain, Configuration flinkConfig, String clusterName) {
        // TODO: unify the visit to connector.call.qingteng-kafka-rest
        if (!flinkConfig.getBoolean(KwaiKafkaOptions.CONNECTOR_CALL_QINGTENG_KAFKA_REST)) {
            throw new RuntimeException(
                    "Unable to get "
                            + clusterName
                            + "'s brokers "
                            + "because connector.call.qingteng-kafka-rest is false");
        }

        String result;
        try {
            result =
                    HttpUtils.sendQingtengHttpGet(
                            domain,
                            flinkConfig,
                            KwaiConstants.QINGTENG_GET_BOOTSTRAPS + "?cluster=" + clusterName);
        } catch (Exception e) {
            throw new RuntimeException("Fail to get brokers for kafka cluster " + clusterName, e);
        }

        String brokerList = KwaiJsonUtils.getValueByKeyFromDataParam(result, "bootstrap");
        if (brokerList != null) {
            return brokerList;
        } else {
            throw new RuntimeException("Fail to get brokers for kafka cluster " + clusterName);
        }
    }

    // The file line's pattern is "|cluster | bootstraps |"
    public static String getStaticBrokers(String cluster) {
        try {
            List<String> allLines = Files.readAllLines(Paths.get(KwaiConstants.BOOTSTRAPS_PATH));
            for (String line : allLines) {
                String[] kv = line.split("\\|");
                if (kv.length >= 3 && cluster.equals(kv[1].trim())) {
                    return kv[2].trim();
                }
            }
        } catch (IOException e) {
            LOG.warn(
                    "ignore kwai kafka got broker list from local file fail for cluster: "
                            + cluster,
                    e);
        }

        LOG.error(
                "Can not find bootstraps for cluster {} from local file {}.",
                cluster,
                KwaiConstants.BOOTSTRAPS_PATH);
        return KwaiConstants.UNAVAILABLE_BOOTSTRAPS;
    }

    public static int getPartitionSampleNum(Properties props) {
        if (props.containsKey(KafkaConstants.KWAI_KAFKA_PARTITION_SAMPLE_NUM)) {
            return Integer.parseInt(
                    props.getProperty(KafkaConstants.KWAI_KAFKA_PARTITION_SAMPLE_NUM));
        }
        return -1;
    }

    public static boolean checkPrefix(String input, String prefix) {
        if (StringUtils.isEmpty(input)) {
            return false;
        }
        return input.startsWith(prefix);
    }

    public static void adjustConsumerAutoCommitConfig(
            Properties consumerProps, boolean isCheckpointingEnabled) {
        boolean commitOnCheckpoint =
                PropertiesUtil.getBoolean(
                        consumerProps, KafkaSourceOptions.COMMIT_OFFSETS_ON_CHECKPOINT.key(), true);
        if (isCheckpointingEnabled) {
            if (commitOnCheckpoint) {
                LOG.warn("Kafka Consumer commit offset on checkpoint, disable auto commit!");
                consumerProps.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
            }
        } else {
            LOG.warn("Flink checkpoint is disabled, enable auto commit!");
            consumerProps.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        }
    }

    public static String getConsumerStrategy(
            String topic, Properties props, Configuration flinkConfig) {
        String kafkaCluster = props.getProperty(KwaiConstants.KWAI_KAFKA_TOPIC_CLUSTER);
        return props.getProperty(
                KwaiKafkaOptions.KWAI_KAFKA_CONSUMER_STRATEGY.key(),
                flinkConfig.getString(
                        KwaiKafkaOptions.KWAI_KAFKA_CONSUMER_STRATEGY.key()
                                + "."
                                + kafkaCluster
                                + "."
                                + topic,
                        flinkConfig.get(KwaiKafkaOptions.KWAI_KAFKA_CONSUMER_STRATEGY)));
    }

    public static Map<String, KeyExchangeEncryptor> getTopicEncryptor(
            Properties properties, String topics, Configuration conf) throws Exception {
        String cluster =
                updateAndGetCluster(conf, properties, conf.get(KwaiOptions.JOB_RUNNTIME_DOMAIN));
        return getTopicEncryptor(
                cluster, topics, conf.getString(KwaiKafkaOptions.KWAI_AUTH_TYPE), conf);
    }

    public static Map<String, KeyExchangeEncryptor> getTopicEncryptor(
            String cluster, String topics, String authType, Configuration flinkConfig)
            throws Exception {
        checkNotNull(topics);

        String owners = checkAppAuthorizationAndOwners();
        String groupId = checkAppAuthorizationAndGroupId();

        if (StringUtils.isEmpty(cluster)) {
            throw new RuntimeException("Get Kafka cluster from QingTeng failed.");
        }

        Map<String, KeyExchangeEncryptor> decryptors = new HashMap<>();
        List<AuthorizationResult> authorizationResults =
                getAuthorizationResult(cluster, topics, owners, groupId, authType, "", flinkConfig);

        if (authorizationResults.isEmpty()) {
            throw new RuntimeException("Authorization results are empty.");
        }

        String keyCenterUrl =
                HttpUtils.getKeyCenterUrl(
                        flinkConfig.getString(KwaiOptions.JOB_RUNNTIME_DOMAIN), flinkConfig);
        for (AuthorizationResult authorizationResult : authorizationResults) {
            KeyExchangeEncryptor encryptor =
                    KeyExchangeEncryptor.newBuilder()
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
        String appAuthorization =
                System.getenv(FlinkKafkaConsumerBase.ENV_KUAISHOU_FLINK_QINGTENG_TOKEN);
        if (!Boolean.parseBoolean(appAuthorization)) {
            throw new RuntimeException(
                    "Yarn didn't give the authorization to the Flink App. "
                            + "Please go to check whether has a correct QingTeng Token.");
        }

        String owners = System.getenv(FlinkKafkaConsumerBase.ENV_KUAISHOU_FLINK_APP_OWNERS);
        if (owners == null || owners.isEmpty()) {
            throw new RuntimeException("Don't have Flink App owners.");
        }

        return owners;
    }

    private static String checkAppAuthorizationAndGroupId() {
        String appAuthorization =
                System.getenv(FlinkKafkaConsumerBase.ENV_KUAISHOU_FLINK_QINGTENG_TOKEN);
        if (!Boolean.parseBoolean(appAuthorization)) {
            throw new RuntimeException(
                    "Yarn didn't give the authorization to the Flink App. "
                            + "Please go to check whether has a correct QingTeng Token.");
        }

        String groupId = System.getenv(KwaiConstants.GROUPID);
        if (groupId == null || groupId.isEmpty()) {
            throw new RuntimeException("Don't have Flink App owner's groupId.");
        }
        return groupId;
    }

    private static List<AuthorizationResult> getAuthorizationResult(
            String cluster,
            String topics,
            String owners,
            String groupId,
            String authType,
            String secretKey,
            Configuration flinkConfig)
            throws Exception {
        List<JsonObject> resourcesArray = new ArrayList<>();
        for (String topic : topics.split(",")) {
            resourcesArray.add(KwaiJsonUtils.createResourceUrnJson(cluster, topic));
        }

        String payload =
                KwaiJsonUtils.createPayloadJson(
                        owners, secretKey, groupId, authType, resourcesArray);
        String authorizationCenterUrl =
                HttpUtils.getAuthorizationCenterUlr(
                        flinkConfig.getString(KwaiOptions.JOB_RUNNTIME_DOMAIN), flinkConfig);

        LOG.info(
                "Fetcher getAuthorizationResult, authorizationCenterUrl:{}, request:{}",
                authorizationCenterUrl,
                payload);
        String response = HttpUtils.sendPost(authorizationCenterUrl, payload);
        LOG.info("Fetcher getAuthorizationResult, response:{}", response);

        return AuthorizationResult.parseAuthorizationResult(owners, groupId, authType, response);
    }

    public static void initKafkaAuthProperties(Properties properties) {
        try {
            String principal = System.getenv(PRINCIPAL);
            String realUser = System.getenv(REALUSER);
            String groupId = System.getenv(GROUPID);
            String authType = System.getenv(AUTHTYPE);
            LOG.info(
                    "initKafkaAuthProperties principal:{}, realUser:{}, groupId:{}, authType:{}",
                    principal,
                    realUser,
                    groupId,
                    authType);
            if (StringUtils.isEmpty(principal)
                    || StringUtils.isEmpty(realUser)
                    || StringUtils.isEmpty(groupId)
                    || StringUtils.isEmpty(authType)) {
                LOG.warn("principal or realUser or groupId or authType is empty.");
            }

            properties.setProperty(PRINCIPAL, principal);
            properties.setProperty(REALUSER, realUser);
            properties.setProperty(GROUPID, groupId);
            properties.setProperty(AUTHTYPE, authType);
            properties.setProperty(
                    TOKEN_GENERATOR,
                    "org.apache.flink.streaming.connectors.kafka.KafkaAuthTokenGenerator");
        } catch (Exception e) {
            LOG.warn("KafkaUtils initKafkaAuthProperties got Exception", e);
        }
    }

    public static OffsetsInitializer.PartitionOffsetsRetriever getOffsetsRetriever(
            Properties properties) {
        String groupId = properties.getProperty(ConsumerConfig.GROUP_ID_CONFIG);
        return new KafkaSourceEnumerator.PartitionOffsetsRetrieverImpl(
                getKafkaConsumer(properties), groupId);
    }

    public static KafkaConsumer<byte[], byte[]> getKafkaConsumer(Properties properties) {
        Properties dynamicConsumerProperties = new Properties();
        deepCopyProperties(properties, dynamicConsumerProperties);
        String clientIdPrefix =
                dynamicConsumerProperties.getProperty(KafkaSourceOptions.CLIENT_ID_PREFIX.key());
        dynamicConsumerProperties.setProperty(
                ConsumerConfig.CLIENT_ID_CONFIG, clientIdPrefix + "-enumerator-consumer");
        dynamicConsumerProperties.setProperty(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getCanonicalName());
        dynamicConsumerProperties.setProperty(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getCanonicalName());
        return new KafkaConsumer<byte[], byte[]>(dynamicConsumerProperties);
    }

    public static void deepCopyProperties(Properties from, Properties to) {
        for (String key : from.stringPropertyNames()) {
            to.setProperty(key, from.getProperty(key));
        }
    }
}
