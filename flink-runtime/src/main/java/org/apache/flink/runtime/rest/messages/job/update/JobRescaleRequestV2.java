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

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

/** The request body for rescaling job. */
public class JobRescaleRequestV2 extends JobUpdateRequestV2 {

    public static final String FIELD_NAME_JOB_PARALLELISM = "job-parallelism";

    public static final String FIELD_NAME_VERTEX_PARALLELISM = "vertex-parallelism";

    @JsonProperty(FIELD_NAME_JOB_PARALLELISM)
    @Nullable
    private final Integer jobParallelism;

    @JsonProperty(FIELD_NAME_VERTEX_PARALLELISM)
    @Nullable
    private final Map<String, Integer> vertexParallelism;

    public JobRescaleRequestV2(
            @Nullable @JsonProperty(FIELD_NAME_JOB_PARALLELISM) Integer jobParallelism,
            @Nullable @JsonProperty(FIELD_NAME_VERTEX_PARALLELISM)
                    Map<String, Integer> vertexParallelism) {
        super(JobUpdateRequestType.RESCALE_JOB);
        this.jobParallelism = jobParallelism;
        this.vertexParallelism = vertexParallelism;
    }

    @JsonIgnore
    public static JobRescaleRequestV2 fromJson(JsonNode node) {
        ObjectMapper objectMapper = new ObjectMapper();
        return new JobRescaleRequestV2(
                node.has(FIELD_NAME_JOB_PARALLELISM)
                                && node.get(FIELD_NAME_JOB_PARALLELISM).canConvertToInt()
                        ? node.get(FIELD_NAME_JOB_PARALLELISM).intValue()
                        : null,
                node.has(FIELD_NAME_VERTEX_PARALLELISM)
                        ? objectMapper.convertValue(
                                node.get(FIELD_NAME_VERTEX_PARALLELISM),
                                new TypeReference<Map<String, Integer>>() {})
                        : null);
    }

    @JsonIgnore
    @Nullable
    public Integer getJobParallelism() {
        return jobParallelism;
    }

    @Nullable
    @JsonIgnore
    public Map<String, Integer> getVertexParallelism() {
        return vertexParallelism;
    }

    @JsonIgnore
    @Override
    public void toJson(JsonGenerator jsonGenerator) throws IOException {
        jsonGenerator.writeStringField(
                FIELD_NAME_UPDATE_TYPE, JobUpdateRequestType.RESCALE_JOB.name());
        jsonGenerator.writeObjectField(FIELD_NAME_JOB_PARALLELISM, jobParallelism);
        jsonGenerator.writeObjectField(FIELD_NAME_VERTEX_PARALLELISM, vertexParallelism);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        JobRescaleRequestV2 that = (JobRescaleRequestV2) o;
        return super.equals(that)
                && Objects.equals(jobParallelism, that.jobParallelism)
                && Objects.equals(vertexParallelism, that.vertexParallelism);
    }

    @Override
    public String toString() {
        return "JobRescaleRequestV2{"
                + "jobParallelism="
                + jobParallelism
                + ", vertexParallelism="
                + vertexParallelism
                + '}';
    }
}
