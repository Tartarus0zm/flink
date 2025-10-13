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

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;

/** The request body for replace the specified job. */
public class JobReplaceRequest extends JobUpdateRequestV2 {

    public static final String FIELD_NAME_JOB_GRAPH = "jobGraphFileName";

    @JsonProperty(FIELD_NAME_JOB_GRAPH)
    private final String jobGraphFileName;

    @JsonCreator
    public JobReplaceRequest(@JsonProperty(FIELD_NAME_JOB_GRAPH) String jobGraphFileName) {
        super(JobUpdateRequestType.REPLACE_JOB);
        this.jobGraphFileName = jobGraphFileName;
    }

    @JsonIgnore
    public static JobReplaceRequest fromJson(JsonNode node) {
        ObjectMapper objectMapper = new ObjectMapper();
        return new JobReplaceRequest(
                objectMapper.convertValue(node.get(FIELD_NAME_JOB_GRAPH), String.class));
    }

    @JsonIgnore
    public String getJobGraphFileName() {
        return jobGraphFileName;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (!super.equals(o)) {
            return false;
        }
        JobReplaceRequest that = (JobReplaceRequest) o;
        return jobGraphFileName.equals(that.jobGraphFileName);
    }

    @Override
    public String toString() {
        return "JobReplaceRequest{" + "jobGraphFileName='" + jobGraphFileName + '\'' + '}';
    }

    @Override
    public void toJson(JsonGenerator jsonGenerator) throws IOException {
        jsonGenerator.writeStringField(
                FIELD_NAME_UPDATE_TYPE, JobUpdateRequestType.REPLACE_JOB.name());
        jsonGenerator.writeStringField(FIELD_NAME_JOB_GRAPH, jobGraphFileName);
    }
}
