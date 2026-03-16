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

package org.apache.flink.util;

import org.apache.flink.configuration.ConfigConstants;

/** This class is for kwai constants. */
public class KwaiConstants {

    public static final String KWAI_SOURCE_OPERATOR_NAME_DEFAULT = "Custom Source";
    public static final String KWAI_SINK_OPERATOR_NAME_DEFAULT = "Custom Sink";
    public static final String FORCE_OVERRIDE_PREFIX = "final.";
    public static final String COMMA = ",";
    public static final String SEMICOLON = ";";
    public static final String UNKNOWN = "unknown";
    public static final String DELIMITER = ":";
    public static final String BOOTSTRAP_SERVERS = "bootstrap.servers";

    /** kafka constants start. */
    public static final String KWAI_KAFKA_TOPIC_CLUSTER = "kwai.kafka.topic.cluster";

    public static final String KWAI_KAFKA_SOURCE_NAME_PREFIX = "KafkaConsumer";
    public static final String KWAI_KAFKA_SINK_NAME_PREFIX = "KafkaProducer";
    public static final String KWAI_HIGH_LEVEL_KAFKA_SOURCE_NAME_PREFIX =
            "FlinkHighLevelKafkaConsumer";

    public static final String KWAI_ASYNC = "Async";
    public static final String KWAI_ADAPTIVE = "Adaptive";

    public static final String GET_KAFKA_TOPIC_CLUSTER_BY_BROKERS_API =
            "/kafka-restful-service-http/api/kafka/topicconsumer/broker/queryClusterByBrokers?";
    public static final String QINGTENG_GET_BOOTSTRAPS =
            "/kafka-restful-service-http/api/kafka/topicconsumer/cluster/queryByCluster";
    public static final String KAFKA_FINAL_PREFIX = FORCE_OVERRIDE_PREFIX + "kafka.";
    public static final String BOOTSTRAPS_PATH =
            System.getenv(ConfigConstants.ENV_FLINK_CONF_DIR) + "/kafka_bootstraps.txt";
    public static final String UNAVAILABLE_BOOTSTRAPS = "UnavailableBootstraps";
    public static final String STAGING_JOB_RUNNTIME_DOMAIN = "staging";
    public static final String PRODUCTION_JOB_RUNNTIME_DOMAIN = "production";
    public static final String TEST_JOB_RUNNTIME_DOMAIN = "test";
    public static final String SINGAPORE_JOB_RUNNTIME_DOMAIN = "singapore";
    public static final String STAGING_QINGTENG_DOMAIN_URL =
            "http://themis-gateway.staging.internal";
    public static final String PRODUCTION_QINGTENG_DOMAIN_URL = "http://themis-gateway.internal";
    public static final String TEST_QINGTENG_DOMAIN_URL = "http://themis-gateway.test.internal";
    public static final String STAGING_QINGTENG_DOMAIN_APPKEY = "92B537EE44A74841895A0DF33CA6144C";
    public static final String PRODUCTION_QINGTENG_DOMAIN_APPKEY =
            "B366E5D216494AF18C1D653AED121F40";
    public static final String TEST_QINGTENG_DOMAIN_APPKEY = "D9D9BA1CC9F44F729A62950DF31DE291";
    public static final String STAGING_QINGTENG_DOMAIN_APPSECRET =
            "A503919AB0C44B8F89410F1E32CF8106";
    public static final String PRODUCTION_QINGTENG_DOMAIN_APPSECRET =
            "7A8E6A5432BB4C0DB29D47574B9B8898";
    public static final String TEST_QINGTENG_DOMAIN_APPSECRET = "9867162EF1A240A697F424D204748FEB";

    public static final String PRODUCTION_AUTHORIZATION_CENTER_URL =
            "http://dsc-auth.internal/dp/auth/kafka/api/authenticate";
    public static final String STAGING_AUTHORIZATION_CENTER_URL =
            "http://dsc-auth.staging.internal/dp/auth/kafka/api/authenticate";
    public static final String TEST_AUTHORIZATION_CENTER_URL =
            "http://rc-dsc-auth.internal/dp/auth/kafka/api/authenticate";
    public static final String SINGAPORE_AUTHORIZATION_CENTER_URL =
            "http://dsc-auth-sgp.internal/dp/auth/kafka/api/authenticate";

    public static final String PRODUCTION_KEYCENTER_URL =
            "http://yz.infra-keycenter-gateway.internal";
    public static final String STAGING_KEYCENTER_URL = "http://kc-gateway.staging.kuaishou.com";
    public static final String TEST_KEYCENTER_URL = "http://kc-gateway.test.gifshow.com";
    public static final String SINGAPORE_KEYCENTER_URL = "http://kc-gateway-sgp.internal";

    public static final String FLINK_KAFKA_SOURCE_FULL_NAME =
            "org.apache.flink.connector.kafka.source.KafkaSource";
    public static final String FLINK_KAFKA_LEGACY_CONSUMER010_CLASS_NAME =
            "org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer010";
    public static final String FLINK_AURON_KAFKA_SOURCE_CLASS_NAME =
            "org.apache.auron.flink.connector.kafka.AuronKafkaSourceFunction";
    public static final String SOURCE_NAME_REGEX =
            ".*" + KWAI_KAFKA_SOURCE_NAME_PREFIX + "\\(.*;.*;.*\\)";

    public static final String TOPIC_NAME_REPLACE_REGEX =
            ".*" + KWAI_KAFKA_SOURCE_NAME_PREFIX + "\\(";

    public static final String CHECK_KAFKA_TOPIC_PARTITIONS_API =
            "/kafka-restful-service-http/api/kafka/topicconsumer/topic/topicconsumer/queryOneTopic?";

    // Kafka metrics
    public static final String KAFKA_TO_FLINK_RECORD_LATENCY = "kafkaToFlinkRecordLatency";

    // Kafka Authorization Constants
    public static final String PRINCIPAL = "kuaishou.bigdata.job.authc.principal";

    public static final String TOKEN = "kuaishou.bigdata.job.authc.token";

    public static final String REALUSER = "kuaishou.bigdata.job.realuser";

    public static final String GROUPID = "kuaishou.bigdata.job.group.id";

    public static final String AUTHTYPE = "kuaishou.bigdata.job.authz.type";

    public static final String TOKEN_GENERATOR = "kuaishou.authorize.token.generator";

    /** kafka constants end. */

    /** kwai env config start. */
    public static final String ENV_KUAISHOU_QUEUE = "KUAISHOU_BIGDATA_QUEUENAME";

    public static final String ENV_KUAISHOU_APP_NAME = "KUAISHOU_BIGDATA_APPNAME";

    public static final String ENV_KWAI_CLUSTER = "kwai-cluster";

    public static final String ENV_KWAI_RETAIN_TM_ON_DEBUG = "RETAIN_TM_ON_DEBUG";

    public static final String ENV_KUAISHOU_BIGDATA_APPNAME = "ENV_KUAISHOU_BIGDATA_APPNAME";

    public static final String ENV_KUAISHOU_USERNAME = "KUAISHOU_BIGDATA_USERNAME";

    public static final String ENV_KUAISHOU_YARN_QUEUE = "KUAISHOU_BIGDATA_YARN_QUEUE";

    public static final String ENV_K8S_CLUSTER_NAME = "K8S_CLUSTER_NAME";

    public static final String ENV_KUAISHOU_BIGDATA_CLUSTERNAME = "KUAISHOU_BIGDATA_CLUSTERNAME";

    public static final String ENV_KUAISHOU_APP_ID = "KUAISHOU_BIGDATA_APPID";

    public static final String ENV_KUAISHOU_APPTYPE = "KUAISHOU_BIGDATA_APPTYPE";

    public static final String ENV_KUAISHOU_HDFS_APPID = "KUAISHOU_HDFS_APPID";

    public static final String ENV_KUAISHOU_BIGDATA_SERVICE_NAME = "KUAISHOU_BIGDATA_SERVICE_NAME";

    public static final String ENV_SWITCH_KWS_ENABLE = "SWITCH_KWS_ENABLE";

    public static final String ENV_KWS_SERVICE_CREDENTIAL = "KWS_SERVICE_CREDENTIAL";

    public static final String ENV_KWS_SERVICE_CATALOG = "KWS_SERVICE_CATALOG";

    public static final String ENV_KWS_SERVICE_NAME = "KWS_SERVICE_NAME";

    public static final String ENV_KWS_SERVICE_REGION = "KWS_SERVICE_REGION";
    /** kwai env config end. */
}
