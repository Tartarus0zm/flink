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

package org.apache.flink.metrics.kafka.gateway;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.metrics.CharacterFilter;
import org.apache.flink.metrics.Metric;
import org.apache.flink.metrics.MetricConfig;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.kafka.gateway.info.MetricDimensionType;
import org.apache.flink.metrics.kafka.gateway.info.MetricInfo;
import org.apache.flink.metrics.kafka.gateway.info.dimension.BaseDimension;
import org.apache.flink.metrics.kafka.gateway.info.dimension.JobManagerDimension;
import org.apache.flink.metrics.kafka.gateway.info.dimension.JobManagerJobDimension;
import org.apache.flink.metrics.kafka.gateway.info.dimension.OperatorDimension;
import org.apache.flink.metrics.kafka.gateway.info.dimension.TaskDimension;
import org.apache.flink.metrics.kafka.gateway.info.dimension.TaskManagerDimension;
import org.apache.flink.metrics.kafka.gateway.info.dimension.TaskManagerJobDimension;
import org.apache.flink.metrics.reporter.MetricReporter;
import org.apache.flink.runtime.metrics.groups.AbstractMetricGroup;
import org.apache.flink.runtime.metrics.groups.FrontMetricGroup;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.apache.flink.metrics.kafka.gateway.KafkaGatewayReporterOptions.CLIENT_IDENTITY;
import static org.apache.flink.metrics.kafka.gateway.KafkaGatewayReporterOptions.CONNECT_TIMEOUT_MS;
import static org.apache.flink.metrics.kafka.gateway.KafkaGatewayReporterOptions.INTERVAL_MS;
import static org.apache.flink.metrics.kafka.gateway.KafkaGatewayReporterOptions.READ_TIMEOUT_MS;
import static org.apache.flink.metrics.kafka.gateway.KafkaGatewayReporterOptions.TOPIC;
import static org.apache.flink.metrics.kafka.gateway.KafkaGatewayReporterOptions.URI;
import static org.apache.flink.metrics.kafka.gateway.KafkaGatewayReporterOptions.URL;

/**
 * {@link MetricReporter} that exports {@link Metric Metrics} to KafkaGateway. For more details, see
 * https://docs.corp.kuaishou.com/d/home/fcAD-6HwO8PMXRHfWhrovZ_AT?channel=docs_search_page .
 */
public class KafkaGatewayReporter implements MetricReporter {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaGatewayReporter.class);
    private static final char DELIMITER = '.';
    private static final String COMPRESS_TYPE = "gzip";
    private static final String METRIC_NAME_UNKNOWN = "unknown";

    private static final String OPERATOR_PREFIX = "taskmanager.job.task.operator.";
    private static final String TASK_PREFIX = "taskmanager.job.task.";
    private static final String JOB_MANAGER_JOB_PREFIX = "jobmanager.job.";
    private static final String TASK_MANAGER_JOB_PREFIX = "taskmanager.job.";
    private static final String TASK_MANAGER_PREFIX = "taskmanager.";
    private static final String JOB_MANAGER_PREFIX = "jobmanager.";
    private static final String OPERATOR_LATENCY_PREFIX = "taskmanager.job.latency.";
    private static final CharacterFilter CHARACTER_FILTER =
            new CharacterFilter() {
                @Override
                public String filterCharacters(String input) {
                    return replaceInvalidChars(input);
                }
            };

    private Map<MetricDimensionType, Map<BaseDimension, MetricInfo>> metricInfoMap;
    private KafkaGatewayClient kafkaGatewayClient;
    private ScheduledExecutorService executorService;
    private String topicName;
    private BaseDimension baseDimension;
    private int interval;

    @Override
    public void open(MetricConfig config) {
        this.executorService =
                Executors.newSingleThreadScheduledExecutor(
                        new ExecutorThreadFactory("Flink-KafkaGatewayReporter"));
        this.topicName = config.getString(TOPIC.key(), null);
        this.metricInfoMap = new ConcurrentHashMap<>();
        String clientIdentity =
                config.getString(CLIENT_IDENTITY.key(), CLIENT_IDENTITY.defaultValue());
        String url = config.getString(URL.key(), URL.defaultValue());
        String uri = config.getString(URI.key(), URI.defaultValue());
        int connectTimeout =
                config.getInteger(CONNECT_TIMEOUT_MS.key(), CONNECT_TIMEOUT_MS.defaultValue());
        int readTimeout = config.getInteger(READ_TIMEOUT_MS.key(), READ_TIMEOUT_MS.defaultValue());
        this.interval = config.getInteger(INTERVAL_MS.key(), INTERVAL_MS.defaultValue());
        kafkaGatewayClient =
                new KafkaGatewayClient(
                        COMPRESS_TYPE, clientIdentity, url, uri, connectTimeout, readTimeout);
        baseDimension = initBaseDimension();

        if (StringUtils.isNotEmpty(topicName)) {
            if (interval < INTERVAL_MS.defaultValue() || interval > Integer.MAX_VALUE) {
                LOG.warn(
                        "The config [interval-ms] value {} reset to {}.",
                        interval,
                        INTERVAL_MS.defaultValue());
                interval = INTERVAL_MS.defaultValue();
            }
            executorService.scheduleAtFixedRate(
                    new ReporterTask(this), interval, interval, TimeUnit.MILLISECONDS);
        }
        baseDimension = initBaseDimension();
        LOG.info(
                "init {} with report interval {} ms, topic name:{}, kafkaGateway url:{}.",
                this.getClass().getName(),
                interval,
                topicName,
                url + uri);
    }

    public int getInterval() {
        return this.interval;
    }

    @VisibleForTesting
    public static BaseDimension initBaseDimension() {
        Map<String, String> env = System.getenv();
        BaseDimension baseDimension = new BaseDimension();
        baseDimension.setAppName(replaceInvalidChars(env.get("kwai-appName")));
        baseDimension.setAppId(replaceInvalidChars(env.get("kwai-appId")));
        baseDimension.setQueue(replaceInvalidChars(env.get("kwai-queue")));
        baseDimension.setCluster(replaceInvalidChars(env.get("kwai-cluster")));
        baseDimension.setContainerId(replaceInvalidChars(env.get("_FLINK_POD_NAME")));
        baseDimension.setHostname(
                replaceInvalidChars(env.getOrDefault("_FLINK_POD_HOST", "HOSTNAME")));
        return baseDimension;
    }

    static HashMap<String, String> replaceInvalidCharsInMap(Map<String, String> variables) {
        HashMap<String, String> ht = new HashMap<>(variables.size());
        for (Map.Entry<String, String> variable : variables.entrySet()) {
            ht.put(variable.getKey(), replaceInvalidChars(variable.getValue()));
        }
        return ht;
    }

    public void report() throws IOException {
        long now = System.currentTimeMillis();
        ArrayList<String> infos = new ArrayList<>();
        for (Entry<MetricDimensionType, Map<BaseDimension, MetricInfo>> entry :
                metricInfoMap.entrySet()) {
            for (Entry<BaseDimension, MetricInfo> dimensionMetricInfoEntry :
                    entry.getValue().entrySet()) {
                infos.add(
                        dimensionMetricInfoEntry
                                .getValue()
                                .getMetricInfoJson(
                                        entry.getKey(), dimensionMetricInfoEntry.getKey(), now));
            }
        }
        LOG.debug(
                "reporter metric info to topic {},metricInfoMap size:{},infos size:{}.",
                topicName,
                metricInfoMap.size(),
                infos.size());
        kafkaGatewayClient.send(infos, topicName);
    }

    @Override
    public void close() {
        if (null != executorService) {
            executorService.shutdownNow();
        }
        if (null != kafkaGatewayClient) {
            try {
                kafkaGatewayClient.close();
            } catch (IOException e) {
                LOG.error("close KafkaGatewayReporter error:", e);
            }
        }
        if (null != metricInfoMap) {
            for (Map<BaseDimension, MetricInfo> metricInfoMap : metricInfoMap.values()) {
                for (MetricInfo metricInfo : metricInfoMap.values()) {
                    metricInfo.clear();
                }
                metricInfoMap.clear();
            }
        }
    }

    @Override
    public void notifyOfAddedMetric(Metric metric, String metricName, MetricGroup group) {
        String fullMetricName = getFullMetricName(metricName, group);
        Tuple3<MetricDimensionType, String, BaseDimension> tuple3 =
                getMetricDimensionTypeByMetricName(metricName, group);
        LOG.debug(
                "add metric fullName:{} ,MetricDimensionType:{}, BaseDimension:{}, shortName: {},type: {}",
                fullMetricName,
                tuple3.f0,
                tuple3.f2,
                tuple3.f1,
                metric.getClass().getName());
        metricInfoMap.computeIfAbsent(tuple3.f0, key -> new ConcurrentHashMap<>());

        if (tuple3.f0.equals(MetricDimensionType.UNKNOWN)
                || tuple3.f1.equals(METRIC_NAME_UNKNOWN)
                || null == tuple3.f2) {
            LOG.warn(
                    "Add unknown metric name {} with type {}, This indicates that the reporter does not support this key type.",
                    fullMetricName,
                    metric.getClass().getName());
        } else {
            metricInfoMap.computeIfPresent(
                    tuple3.f0,
                    (metricTopic, dimensionMetricInfoMap) -> {
                        dimensionMetricInfoMap.computeIfAbsent(tuple3.f2, key -> new MetricInfo());
                        dimensionMetricInfoMap.get(tuple3.f2).addMetric(tuple3.f1, metric);
                        return dimensionMetricInfoMap;
                    });
        }
    }

    @Override
    public void notifyOfRemovedMetric(Metric metric, String metricName, MetricGroup group) {
        String fullMetricName = getFullMetricName(metricName, group);
        Tuple3<MetricDimensionType, String, BaseDimension> tuple3 =
                getMetricDimensionTypeByMetricName(metricName, group);

        if (tuple3.f0.equals(MetricDimensionType.UNKNOWN)
                || tuple3.f1.equals(METRIC_NAME_UNKNOWN)
                || null == tuple3.f2) {
            LOG.warn(
                    "Remove unknown metric name {} with type {}, This indicates that the reporter does not support this key type",
                    fullMetricName,
                    metric.getClass().getName());
        } else {
            metricInfoMap.computeIfPresent(
                    tuple3.f0,
                    (metricTopic, dimensionMetricInfoMap) -> {
                        dimensionMetricInfoMap.computeIfPresent(
                                tuple3.f2,
                                (dimension, metricInfo) -> {
                                    metricInfo.removeMetric(tuple3.f1, metric);
                                    return metricInfo;
                                });
                        return dimensionMetricInfoMap;
                    });
        }
    }

    private String getFullMetricName(String metricName, MetricGroup group) {
        return ((FrontMetricGroup<AbstractMetricGroup<?>>) group)
                        .getLogicalScope(CHARACTER_FILTER, DELIMITER)
                + DELIMITER
                + replaceInvalidChars(metricName);
    }

    @VisibleForTesting
    public Map<MetricDimensionType, Map<BaseDimension, MetricInfo>> getMetricInfoMap() {
        return metricInfoMap;
    }

    private Tuple3<MetricDimensionType, String, BaseDimension> getMetricDimensionTypeByMetricName(
            String metricName, MetricGroup group) {
        String fullMetricName = getFullMetricName(metricName, group);
        HashMap<String, String> groupAllVariables =
                replaceInvalidCharsInMap(group.getAllVariables());
        MetricDimensionType dimensionType = MetricDimensionType.UNKNOWN;
        String shortMetricName = METRIC_NAME_UNKNOWN;
        BaseDimension dimension = null;
        if (fullMetricName.startsWith(OPERATOR_LATENCY_PREFIX)) {
            dimensionType = MetricDimensionType.OPERATOR;
            shortMetricName = fullMetricName.substring(TASK_MANAGER_JOB_PREFIX.length());
            dimension = new OperatorDimension(groupAllVariables, baseDimension);
        } else if (fullMetricName.startsWith(OPERATOR_PREFIX)) {
            dimensionType = MetricDimensionType.OPERATOR;
            shortMetricName = fullMetricName.substring(OPERATOR_PREFIX.length());
            dimension = new OperatorDimension(groupAllVariables, baseDimension);
        } else if (fullMetricName.startsWith(TASK_PREFIX)) {
            dimensionType = MetricDimensionType.TASK;
            shortMetricName = fullMetricName.substring(TASK_PREFIX.length());
            dimension = new TaskDimension(groupAllVariables, baseDimension);
        } else if (fullMetricName.startsWith(JOB_MANAGER_JOB_PREFIX)) {
            dimensionType = MetricDimensionType.JOB_MANAGER_JOB;
            shortMetricName = fullMetricName.substring(JOB_MANAGER_JOB_PREFIX.length());
            dimension = new JobManagerJobDimension(groupAllVariables, baseDimension);
        } else if (fullMetricName.startsWith(TASK_MANAGER_JOB_PREFIX)) {
            dimensionType = MetricDimensionType.TASK_MANAGER_JOB;
            shortMetricName = fullMetricName.substring(TASK_MANAGER_JOB_PREFIX.length());
            dimension = new TaskManagerJobDimension(groupAllVariables, baseDimension);
        } else if (fullMetricName.startsWith(JOB_MANAGER_PREFIX)) {
            dimensionType = MetricDimensionType.JOB_MANAGER;
            shortMetricName = fullMetricName.substring(JOB_MANAGER_PREFIX.length());
            dimension = new JobManagerDimension(groupAllVariables, baseDimension);
        } else if (fullMetricName.startsWith(TASK_MANAGER_PREFIX)) {
            dimensionType = MetricDimensionType.TASK_MANAGER;
            shortMetricName = fullMetricName.substring(TASK_MANAGER_PREFIX.length());
            dimension = new TaskManagerDimension(groupAllVariables, baseDimension);
        }

        return Tuple3.of(dimensionType, shortMetricName, dimension);
    }

    /**
     * Lightweight method to replace unsupported characters. If the string does not contain any
     * unsupported characters, this method creates no new string (and in fact no new objects at
     * all).
     *
     * <p>Replacements:
     *
     * <ul>
     *   <li>{@code "} is removed
     *   <li>{@code space} is replaced by {@code _} (underscore)
     *   <li>{@code , = ; : ? ' *} are replaced by {@code -} (hyphen)
     * </ul>
     */
    static String replaceInvalidChars(String str) {
        if (null == str) {
            return null;
        }
        char[] chars = null;
        final int strLen = str.length();
        int pos = 0;

        for (int i = 0; i < strLen; i++) {
            final char c = str.charAt(i);
            switch (c) {
                case '>':
                case '<':
                case '"':
                    // remove character by not moving cursor
                    if (chars == null) {
                        chars = str.toCharArray();
                    }
                    break;

                case ' ':
                    if (chars == null) {
                        chars = str.toCharArray();
                    }
                    chars[pos++] = '_';
                    break;

                case ',':
                case '=':
                case ';':
                case ':':
                case '?':
                case '\'':
                case '*':
                    if (chars == null) {
                        chars = str.toCharArray();
                    }
                    chars[pos++] = '-';
                    break;

                default:
                    if (chars != null) {
                        chars[pos] = c;
                    }
                    pos++;
            }
        }

        return chars == null ? str : new String(chars, 0, pos);
    }

    private static final class ReporterTask implements Runnable {
        private KafkaGatewayReporter reporter;

        public ReporterTask(KafkaGatewayReporter reporter) {
            this.reporter = reporter;
        }

        @Override
        public void run() {
            try {
                reporter.report();
            } catch (Throwable t) {
                LOG.warn("Error while reporting metrics", t);
            }
        }
    }
}
