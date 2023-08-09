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
package org.apache.flink.metrics.kafkagateway.info;

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Histogram;
import org.apache.flink.metrics.Meter;
import org.apache.flink.metrics.Metric;
import org.apache.flink.metrics.kafkagateway.info.dimension.BaseDimension;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.PropertyNamingStrategy;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A MetricInfo stores all {@link org.apache.flink.metrics.Metric} that belong to the same {@link
 * BaseDimension}.
 */
public class MetricInfo {
    private static final Logger LOG = LoggerFactory.getLogger(MetricInfo.class);
    protected static final ObjectMapper OBJECT_MAPPER =
            new ObjectMapper()
                    .disable(SerializationFeature.FAIL_ON_EMPTY_BEANS)
                    .disable(SerializationFeature.FAIL_ON_UNWRAPPED_TYPE_IDENTIFIERS)
                    .setPropertyNamingStrategy(PropertyNamingStrategy.LOWER_CAMEL_CASE);

    protected Map<String, Gauge> gauges = new ConcurrentHashMap<>();
    protected Map<String, Counter> counters = new ConcurrentHashMap<>();
    protected Map<String, Meter> meters = new ConcurrentHashMap<>();
    protected Map<String, Histogram> histograms = new ConcurrentHashMap<>();

    public MetricInfo() {}

    public void addMetric(String shortMetricName, Metric metric) {
        if (metric instanceof Gauge) {
            gauges.put(shortMetricName, (Gauge) metric);
        } else if (metric instanceof Counter) {
            counters.put(shortMetricName, (Counter) metric);
        } else if (metric instanceof Meter) {
            meters.put(shortMetricName, (Meter) metric);
        } else if (metric instanceof Histogram) {
            histograms.put(shortMetricName, (Histogram) metric);
        } else {
            LOG.warn(
                    "Cannot add unknown key type {}, This indicates that the reporter "
                            + "does not support this key type.",
                    metric.getClass().getName());
        }
    }

    public void removeMetric(String shortMetricName, Metric metric) {
        if (metric instanceof Gauge) {
            gauges.remove(shortMetricName);
        } else if (metric instanceof Counter) {
            counters.remove(shortMetricName);
        } else if (metric instanceof Meter) {
            meters.remove(shortMetricName);
        } else if (metric instanceof Histogram) {
            histograms.remove(shortMetricName);
        } else {
            LOG.warn(
                    "Cannot remove unknown key type {}, This indicates that the reporter "
                            + "does not support this key type.",
                    metric.getClass().getName());
        }
    }

    /**
     * Package the dimension type、dimension info、timestamp and metrics into JSON, with a similar
     * structure '{"dimension_type":"OPERATOR","dimension_info":null,"metric_info":null,"timestamp":1689058204197}'
     *
     * @param type dimension type
     * @param dimension metric dimension info
     * @param timestamp report timestamp
     * @return
     * @throws JsonProcessingException
     */
    public String getMetricInfoJson(
            MetricDimensionType type, BaseDimension dimension, long timestamp)
            throws JsonProcessingException {
        LOG.debug(
                "get MetricInfo Json with dimension {},counterSize:{},gaugeSize:{},MeterSize:{},histogramSize:{}.",
                dimension,
                counters.size(),
                gauges.size(),
                meters.size(),
                histograms.size());
        JsonNode jsonNode = OBJECT_MAPPER.valueToTree(dimension);
		ObjectNode dimensionNode = jsonNode.deepCopy();
        ObjectNode root = getObjectNode();
		ObjectNode metricNode = getObjectNode();
		addCounterInfo(metricNode);
		addGaugeInfo(metricNode);
		addMeterInfo(metricNode);
		addHistogramInfo(metricNode);

        root.put("dimension_type", String.valueOf(type));
        root.put("dimension_info", dimensionNode);
        root.put("metric_info", metricNode);
        root.put("timestamp", timestamp);
        String json = getJsonString(root);
        return json;
    }

    public static ObjectNode getObjectNode() {
        return OBJECT_MAPPER.createObjectNode();
    }

    public static String getJsonString(ObjectNode objectNode) throws JsonProcessingException {
        return OBJECT_MAPPER.writeValueAsString(objectNode);
    }

    public void addGaugeInfo(ObjectNode root) {
        for (Entry<String, Gauge> stringGaugeEntry : gauges.entrySet()) {
            root.put(
                    stringGaugeEntry.getKey(),
                    OBJECT_MAPPER.valueToTree(stringGaugeEntry.getValue().getValue()));
        }
    }

    public void addMeterInfo(ObjectNode root) {
        for (Entry<String, Meter> entry : meters.entrySet()) {
            root.put(entry.getKey(), entry.getValue().getRate());
        }
    }

    public void addCounterInfo(ObjectNode root) {
        for (Entry<String, Counter> entry : counters.entrySet()) {
            root.put(entry.getKey(), entry.getValue().getCount());
        }
    }

    public void addHistogramInfo(ObjectNode root) {
        for (Entry<String, Histogram> entry : histograms.entrySet()) {
            HashMap<String, Double> map = new HashMap<>();
            map.put("count", (double) entry.getValue().getCount());
            map.put("avg", entry.getValue().getStatistics().getMean());
            map.put("stddev", entry.getValue().getStatistics().getStdDev());
            map.put("max", (double) entry.getValue().getStatistics().getMax());
            map.put("min", (double) entry.getValue().getStatistics().getMin());
            map.put("p50", entry.getValue().getStatistics().getQuantile(0.5));
            map.put("p75", entry.getValue().getStatistics().getQuantile(0.75));
            map.put("p95", entry.getValue().getStatistics().getQuantile(0.95));
            map.put("p98", entry.getValue().getStatistics().getQuantile(0.98));
            map.put("p99", entry.getValue().getStatistics().getQuantile(0.99));
            map.put("p999", entry.getValue().getStatistics().getQuantile(0.999));
            root.put(entry.getKey(), OBJECT_MAPPER.valueToTree(map));
        }
    }

    public void clear() {
        gauges.clear();
        counters.clear();
        meters.clear();
        histograms.clear();
    }
}
