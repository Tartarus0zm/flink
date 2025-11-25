/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.util;

import org.apache.flink.util.jackson.JacksonMapperFactory;

import org.apache.flink.shaded.gson.com.google.gson.Gson;
import org.apache.flink.shaded.gson.com.google.gson.JsonObject;
import org.apache.flink.shaded.gson.com.google.gson.JsonParser;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** This utils is for handle json data. */
public class KwaiJsonUtils {

    private static final Logger LOG = LoggerFactory.getLogger(KwaiJsonUtils.class);

    public static String parseJsonAndGetData(String jsonResponse) {
        if (StringUtils.isEmpty(jsonResponse)) {
            throw new RuntimeException("json is null or empty.");
        }
        try {
            ObjectMapper objectMapper = JacksonMapperFactory.createObjectMapper();
            JsonNode jsonNode = objectMapper.readTree(jsonResponse);

            if (!jsonNode.has("code") || jsonNode.get("code").asInt() != 0) {
                String errorMessage =
                        jsonNode.has("message") ? jsonNode.get("message").asText() : null;
                throw new RuntimeException("json response has a error message: " + errorMessage);
            }
            return jsonNode.get("data").asText(null);
        } catch (Exception e) {
            // ignore
            LOG.warn("Parse Json Response fail: {}", jsonResponse, e);
        }
        return null;
    }

    public static String getValueByKeyFromDataParam(String jsonResponse, String key) {
        if (StringUtils.isEmpty(jsonResponse)) {
            throw new RuntimeException("json is null or empty.");
        }
        try {
            ObjectMapper objectMapper = JacksonMapperFactory.createObjectMapper();
            JsonNode jsonNode = objectMapper.readTree(jsonResponse);

            if (!jsonNode.has("code") || jsonNode.get("code").asInt() != 0) {
                String errorMessage =
                        jsonNode.has("message") ? jsonNode.get("message").asText() : null;
                throw new RuntimeException("json response has a error message:" + errorMessage);
            }
            if (jsonNode.has("data") && jsonNode.get("data").has(key)) {
                return jsonNode.get("data").get(key).asText(null);
            }
        } catch (Exception e) {
            // ignore
            LOG.warn("Parse Json Response fail: {}", jsonResponse, e);
        }
        return null;
    }

    public static String parseKafkaClusterResult(String response) {
        if (StringUtils.isEmpty(response)) {
            throw new RuntimeException("Kafka cluster response is null or empty.");
        }

        String cluster = null;
        JsonObject rawJsonObject = new JsonParser().parse(response).getAsJsonObject();

        if (!rawJsonObject.has("code") || rawJsonObject.get("code").getAsInt() != 0) {
            String errorMessage =
                    rawJsonObject.has("message")
                            ? rawJsonObject.get("message").getAsString()
                            : null;
            throw new RuntimeException(
                    "Kafka cluster response has a error message:" + errorMessage);
        }

        try {
            cluster = rawJsonObject.has("data") ? rawJsonObject.get("data").getAsString() : null;
        } catch (Exception e) {
            LOG.warn("Parse kafka cluster result got Exception", e);
        }

        return cluster;
    }

    public static String createPayloadJson(
            String owners,
            String secretKey,
            String groupId,
            String authType,
            List<JsonObject> resources) {
        checkNotNull(owners);
        checkNotNull(secretKey);
        checkNotNull(groupId);
        checkNotNull(authType);
        checkNotNull(resources);

        if (owners.isEmpty() || resources.size() <= 0) {
            return null;
        }

        return new Gson()
                .toJson(
                        new AuthorizationPayload(
                                Arrays.asList(owners.split(",")),
                                secretKey,
                                groupId,
                                authType,
                                resources));
    }

    public static JsonObject createResourceUrnJson(String cluster, String topic) {
        checkNotNull(cluster);
        checkNotNull(topic);

        JsonObject jsonObject = new JsonObject();
        jsonObject.addProperty("resourceUrn", "ks:kafka/topic:" + cluster + "/" + topic);
        jsonObject.addProperty("action", "READ");

        return jsonObject;
    }

    private static class AuthorizationPayload {
        private List<String> userNames;
        private String secretKey;
        private String groupId;
        private String authType;
        private List<JsonObject> resources;

        AuthorizationPayload(
                List<String> userNames,
                String secretKey,
                String groupId,
                String authType,
                List<JsonObject> resources) {
            this.userNames = userNames;
            this.secretKey = secretKey;
            this.groupId = groupId;
            this.authType = authType;
            this.resources = resources;
        }
    }
}
