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

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
}
