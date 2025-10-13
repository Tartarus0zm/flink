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

package org.apache.flink.runtime.rest.messages.job.update;

import org.apache.flink.runtime.update.JobUpdateRequestType;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import javax.annotation.Nonnull;

import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;

/** The request body for update the specified configuration of job. */
public class JobConfigUpdateRequestV2 extends JobUpdateRequestV2 {

    private static final String FIELD_NAME_NEW_CONFIG = "new-config";

    @JsonProperty(FIELD_NAME_NEW_CONFIG)
    private final Map<String, String> config;

    public JobConfigUpdateRequestV2(
            @JsonProperty(FIELD_NAME_NEW_CONFIG) @Nonnull Map<String, String> config) {
        super(JobUpdateRequestType.UPDATE_CONFIG);
        this.config = config;
    }

    @JsonIgnore
    public static JobConfigUpdateRequestV2 fromJson(JsonNode node) {
        ObjectMapper objectMapper = new ObjectMapper();
        return new JobConfigUpdateRequestV2(
                node.has(FIELD_NAME_NEW_CONFIG)
                        ? objectMapper.convertValue(
                                node.get(FIELD_NAME_NEW_CONFIG),
                                new TypeReference<Map<String, String>>() {})
                        : Collections.emptyMap());
    }

    @JsonIgnore
    public Map<String, String> getConfig() {
        return this.config;
    }

    @JsonIgnore
    @Override
    public void toJson(JsonGenerator jsonGenerator) throws IOException {
        jsonGenerator.writeStringField(
                FIELD_NAME_UPDATE_TYPE, JobUpdateRequestType.UPDATE_CONFIG.name());
        jsonGenerator.writeObjectField(FIELD_NAME_NEW_CONFIG, config);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        JobConfigUpdateRequestV2 that = (JobConfigUpdateRequestV2) o;
        return Objects.equals(config, that.config);
    }

    @Override
    public String toString() {
        return "JobConfigUpdateRequestV2{" + "config=" + config + '}';
    }
}
