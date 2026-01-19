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

package org.apache.flink.configuration;

import org.apache.flink.util.KwaiConstants;

import java.util.HashMap;
import java.util.Map;

import static org.apache.flink.configuration.ConfigOptions.key;

/** This class is for kwai define options. */
public class KwaiOptions {

    public static final ConfigOption<Long> KWAI_WATERMARK_TIMEOUT =
            key("kwai.watermark.timeout")
                    .longType()
                    .defaultValue(-1L)
                    .withDescription(
                            "After the timeout(ms), Watermark starts to advance automatically.");

    public static final ConfigOption<String> JOB_RUNNTIME_DOMAIN =
            key("job.runntime.domain")
                    .stringType()
                    .defaultValue(KwaiConstants.PRODUCTION_JOB_RUNNTIME_DOMAIN);

    public static final ConfigOption<Boolean> KWAI_KAFKA_SOURCE_PARALLELISM_NORMALIZATION_ENABLED =
            key("kwai.kafka.source.parallelism.normalization.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Whether to enable Kafka Source parallelism optimization.");

    public static final ConfigOption<Boolean> KWAI_KAFKA_SOURCE_OPERATOR_DISABLE_CHAINING =
            key("kwai.kafka.source.operator-chaining.disabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Whether to disable Kafka Source operator chaining.");

    public static final ConfigOption<PartitionerType>
            KWAI_KAFKA_SOURCE_DISABLE_CHAINING_PARTITIONER =
                    key("kwai.kafka.source.operator-chaining-disabled.partitioner")
                            .enumType(PartitionerType.class)
                            .noDefaultValue()
                            .withDescription(
                                    "What partitioning strategy is used after source operator disabled chaining\n"
                                            + "When enabled (using enum value):\n"
                                            + "  - REBALANCE: Rebalance partitions across all downstream operators\n"
                                            + "  - RESCALE: Rescale partitions based on current parallelism\n"
                                            + "No default value means Flink will use its inherent behavior (which may change across versions).");

    public static final ConfigOption<Map<String, String>> KWAI_QINGTENG_DOMAIN_URL_MAP =
            ConfigOptions.key("kwai.qingteng.domain.url.map")
                    .mapType()
                    .defaultValue(
                            new HashMap<String, String>() {
                                {
                                    put(
                                            KwaiConstants.STAGING_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.STAGING_QINGTENG_DOMAIN_URL);
                                    put(
                                            KwaiConstants.PRODUCTION_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.PRODUCTION_QINGTENG_DOMAIN_URL);
                                    put(
                                            KwaiConstants.TEST_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.TEST_QINGTENG_DOMAIN_URL);
                                    put(KwaiConstants.SINGAPORE_JOB_RUNNTIME_DOMAIN, "");
                                }
                            })
                    .withDescription("the map contains all environment domains url.");

    public static final ConfigOption<String> KWAI_QINGTENG_DOMAIN_URL =
            ConfigOptions.key("qingteng.domain.url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "if this option is not exist, will find from ${kwai.qingteng.domain.url.map}");

    public static final ConfigOption<Map<String, String>> KWAI_QINGTENG_DOMAIN_APP_KEY_MAP =
            ConfigOptions.key("kwai.qingteng.domain.app-key.map")
                    .mapType()
                    .defaultValue(
                            new HashMap<String, String>() {
                                {
                                    put(
                                            KwaiConstants.STAGING_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.STAGING_QINGTENG_DOMAIN_APPKEY);
                                    put(
                                            KwaiConstants.PRODUCTION_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.PRODUCTION_QINGTENG_DOMAIN_APPKEY);
                                    put(
                                            KwaiConstants.TEST_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.TEST_QINGTENG_DOMAIN_APPKEY);
                                    put(KwaiConstants.SINGAPORE_JOB_RUNNTIME_DOMAIN, "");
                                }
                            })
                    .withDescription("the map contains all environment domains app key.");

    public static final ConfigOption<String> KWAI_QINGTENG_DOMAIN_APP_KEY =
            ConfigOptions.key("qingteng.domain.appkey")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "if this option is not exist, will find from ${kwai.qingteng.domain.app-key.map}");

    public static final ConfigOption<Map<String, String>> KWAI_QINGTENG_DOMAIN_APP_SECRET_MAP =
            ConfigOptions.key("kwai.qingteng.domain.app-secret.map")
                    .mapType()
                    .defaultValue(
                            new HashMap<String, String>() {
                                {
                                    put(
                                            KwaiConstants.STAGING_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.STAGING_QINGTENG_DOMAIN_APPSECRET);
                                    put(
                                            KwaiConstants.PRODUCTION_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.PRODUCTION_QINGTENG_DOMAIN_APPSECRET);
                                    put(
                                            KwaiConstants.TEST_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.TEST_QINGTENG_DOMAIN_APPSECRET);
                                    put(KwaiConstants.SINGAPORE_JOB_RUNNTIME_DOMAIN, "");
                                }
                            })
                    .withDescription("the map contains all environment domains url.");

    public static final ConfigOption<String> KWAI_QINGTENG_DOMAIN_APP_SECRET =
            ConfigOptions.key("qingteng.domain.appsecret")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "if this option is not exist, will find from ${kwai.qingteng.domain.app-secret.map}");

    public static final ConfigOption<String> KWAI_QINGTENG_DOMAIN_AUTHORIZATION_CENTER_URL =
            ConfigOptions.key("qingteng.domain.authorization.center-url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "if this option is not exist, will find from ${kwai.qingteng.domain.authorization.center-url.map}");

    public static final ConfigOption<Map<String, String>>
            KWAI_QINGTENG_DOMAIN_AUTHORIZATION_CENTER_URL_MAP =
                    ConfigOptions.key("kwai.qingteng.domain.authorization.center-url.map")
                            .mapType()
                            .defaultValue(
                                    new HashMap<String, String>() {
                                        {
                                            put(
                                                    KwaiConstants.STAGING_JOB_RUNNTIME_DOMAIN,
                                                    KwaiConstants.STAGING_AUTHORIZATION_CENTER_URL);
                                            put(
                                                    KwaiConstants.PRODUCTION_JOB_RUNNTIME_DOMAIN,
                                                    KwaiConstants
                                                            .PRODUCTION_AUTHORIZATION_CENTER_URL);
                                            put(
                                                    KwaiConstants.TEST_JOB_RUNNTIME_DOMAIN,
                                                    KwaiConstants.TEST_AUTHORIZATION_CENTER_URL);
                                            put(
                                                    KwaiConstants.SINGAPORE_JOB_RUNNTIME_DOMAIN,
                                                    KwaiConstants
                                                            .SINGAPORE_AUTHORIZATION_CENTER_URL);
                                        }
                                    })
                            .withDescription("the map contains all environment domains url.");

    public static final ConfigOption<String> KWAI_QINGTENG_DOMAIN_KEYCENTER_URL =
            ConfigOptions.key("qingteng.domain.keycenter-url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "if this option is not exist, will find from ${kwai.qingteng.domain.keycenter-url.map}");

    public static final ConfigOption<Map<String, String>> KWAI_QINGTENG_DOMAIN_KEYCENTER_URL_MAP =
            ConfigOptions.key("kwai.qingteng.domain.keycenter-url.map")
                    .mapType()
                    .defaultValue(
                            new HashMap<String, String>() {
                                {
                                    put(
                                            KwaiConstants.STAGING_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.STAGING_KEYCENTER_URL);
                                    put(
                                            KwaiConstants.PRODUCTION_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.PRODUCTION_KEYCENTER_URL);
                                    put(
                                            KwaiConstants.TEST_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.TEST_KEYCENTER_URL);
                                    put(
                                            KwaiConstants.SINGAPORE_JOB_RUNNTIME_DOMAIN,
                                            KwaiConstants.SINGAPORE_KEYCENTER_URL);
                                }
                            })
                    .withDescription("the map contains all environment domains url.");

    // Only config realtime jobs currently.
    public static final ConfigOption<String> EXCEPTION_SENDER_TOPIC =
            key("jobmanager.exception.sender.topic")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The kafka topic to send when the job or the checkpoint encounter exceptions.");

    // Only config realtime jobs currently.
    public static final ConfigOption<String> EXCEPTION_SENDER_BOOTSTRAP_SERVERS =
            key("jobmanager.exception.sender.bootstrap-servers")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The kafka bootstrapServers to send when the job or the checkpoint encounter exceptions.");

    public static final ConfigOption<Boolean> KWAI_ADAPTIVE_PARTITIONER_ENABLED =
            key("kwai.adaptive.partitioner.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "When it is Rebalance/Rescale policy, "
                                    + "whether to select a partially optimal channel to write out the data.");

    public static final ConfigOption<Integer> KWAI_ADAPTIVE_PARTITIONER_MAX_TRAVERSE_SIZE =
            key("kwai.adaptive.partitioner.max-traverse-size")
                    .intType()
                    .defaultValue(5)
                    .withDescription(
                            "When the adaptive partitioner is turned on, it continuously looks for N channels and finds the one with the lowest load.");

    public static final ConfigOption<Boolean> KWAI_AUTO_RESCALE_PARTITIONER_ENABLED =
            key("kwai.flink.auto.rescale.partitioner.enable")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Parallelism of upstream and downstream operators is multiplicative, "
                                    + "whether to use rescale instead of rebalance partitioner.");

    public static final ConfigOption<Boolean> KWAI_FLINK_CLIENT_UPLOAD_HADOOP_CONF =
            ConfigOptions.key("kwai.flink.client.upload.hadoop.conf")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to upload Hadoop configuration to cluster from client.");

    public static final ConfigOption<String> KWAI_FLINK_DOCUMENT =
            ConfigOptions.key("kwai.flink.document")
                    .stringType()
                    .defaultValue(
                            "https://docs.corp.kuaishou.com/k/home/VNyfSmvKp7tE/fcADuRjM2JhdUyX-9kVickJBw#section=h.thefvz9q09lk")
                    .withDescription("Kwai Flink helpful guide document for user.");

    // KWS
    /** The address to request kws credential. */
    public static final ConfigOption<String> KWS_KAUTH_ADDRESS =
            key("kwai.kws.kauth.address")
                    .stringType()
                    .defaultValue("http://kauth-server.internal")
                    .withDescription("The address to request kws credential");

    /** Whether job should fast fail, when generate kws credential got exception. */
    public static final ConfigOption<Boolean> FAST_FAIL_ON_KWS_ERROR =
            key("kwai.kws.kauth.fast-fail")
                    .booleanType()
                    .defaultValue(true)
                    .withDeprecatedKeys("kwai.kws.kauth.fast-fail-on-credential-error")
                    .withDescription(
                            "Whether job should fast fail, when generate kws credential got exception");

    public static final String DEFAULT_REGION_KWS_PATH = "/rest/platformSecurity/buildCredential";
    public static final Map<String, String> DEFAULT_REGION_KWS_PATH_MAP =
            new HashMap<String, String>() {
                {
                    put(Region.HB1.name(), DEFAULT_REGION_KWS_PATH);
                    put(Region.HB2.name(), DEFAULT_REGION_KWS_PATH.replace("/rest", "/rest/hb2"));
                    put(Region.SGP.name(), DEFAULT_REGION_KWS_PATH.replace("/rest", "/rest/sgp"));
                    put(Region.HN1.name(), DEFAULT_REGION_KWS_PATH.replace("/rest", "/rest/hn"));
                }
            };

    /** The incremental path of kauth for request kws credential. */
    public static final ConfigOption<Map<String, String>> KWS_KAUTH_PATH =
            key("kwai.kws.kuath.path")
                    .mapType()
                    .noDefaultValue()
                    .withDescription(
                            "The path of kauth for request kws credential. eg: TWS1:/rest/tws1/path,TWS2:/rest/tws2/path");

    // ------------------------------------------------------------------------
    //  HDFS Parameters
    // ------------------------------------------------------------------------

    public static final ConfigOption<Integer> KUAISHOU_JOB_PRIORITY =
            key("kuaishou.bigdata.job.priority.v2")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "Job priority, values in (0,1,2,3). The value decide the speed of hdfs read and write and son on.");

    public static final ConfigOption<Integer> KUAISHOU_HDFS_PRIORITY =
            key("dfs.client.limiting.lease.priority")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "hdfs priority, values in (0,1,2,3). The value decide the speed of hdfs read and write and son on.");

    public static final ConfigOption<String> KUAISHOU_HDFS_SOURCE_TYPE =
            key("dfs.client.limiting.lease.source.type")
                    .stringType()
                    .defaultValue("FLINK")
                    .withDescription("It represents the source of reading and writing HDFS.");

    public static final ConfigOption<String> KUAISHOU_JOB_TYPE =
            key("kuaishou.bigdata.job.type")
                    .stringType()
                    .defaultValue("FLINK-JOB")
                    .withDescription(
                            "It represents the role of reading and writing HDFS. The values can be FLINK-JOB,FLINK-HS");

    public static final ConfigOption<String> KUAISHOU_HDFS_TAG =
            key("dfs.client.limiting.lease.tag.name")
                    .stringType()
                    .defaultValue("FLINK-JOB")
                    .withDescription(
                            "It represents the role of reading and writing HDFS. The values can be FLINK-JOB,FLINK-HS");

    public static final ConfigOption<String> KUAISHOU_HDFS_CONF_TENANT =
            key("kuaishou.bigdata.job.tenant.name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("It represents the hadoop user of reading and writing HDFS.");

    public static final ConfigOption<String> KUAISHOU_HDFS_CONF_DAGID =
            key("kuaishou.dataarch.hadoop.namenode-limit.dag.id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "It represents the appName or dagId of reading and writing HDFS.");

    public static final ConfigOption<String> KUAISHOU_HDFS_CONF_APPID =
            key("kuaishou.dataarch.hadoop.namenode-limit.application.id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("It represents the appId of reading and writing HDFS.");

    /** The region of host. */
    public enum Region {
        HB1,
        HB2,
        SGP,
        HN1
    }

    /** The partitioner type after disabled source chaining. */
    public enum PartitionerType {
        REBALANCE,
        RESCALE
    }
}
