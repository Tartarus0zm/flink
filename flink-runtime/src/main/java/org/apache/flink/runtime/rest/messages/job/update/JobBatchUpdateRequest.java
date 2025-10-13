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

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.rest.messages.RequestBody;
import org.apache.flink.runtime.update.JobUpdateRequestType;
import org.apache.flink.util.Preconditions;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationContext;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.SerializerProvider;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonSerialize;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ser.std.StdSerializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestV2.FIELD_NAME_UPDATE_TYPE;

/** The request body for batch update job. */
@JsonSerialize(using = JobBatchUpdateRequest.Serializer.class)
@JsonDeserialize(using = JobBatchUpdateRequest.Deserializer.class)
public class JobBatchUpdateRequest implements RequestBody {

    public static final String FIELD_NAME_REQUEST_FROM = "request-from";

    public static final String FIELD_NAME_UPDATE_REASON = "reason";

    public static final String FIELD_NAME_REQUESTS = "requests";

    public static final String FIELD_NAME_REQUEST_JOB_ID = "job-id";

    public static final String FIELD_NAME_CONFIGURATION = "configuration";

    private final String requestFrom;

    private final String reason;

    private final List<JobUpdateRequestV2> requests;

    private final JobID jobId;

    private final Map<String, String> configuration;

    public JobBatchUpdateRequest(
            String requestFrom,
            String reason,
            List<JobUpdateRequestV2> requests,
            String jobId,
            Map<String, String> configuration) {
        Preconditions.checkNotNull(requestFrom);
        Preconditions.checkNotNull(reason);
        Preconditions.checkState(requestFrom.trim().length() > 0);
        Preconditions.checkState(reason.trim().length() > 0);
        this.requestFrom = requestFrom;
        this.reason = reason;
        this.requests = Preconditions.checkNotNull(requests);
        this.jobId = JobID.fromHexString(Preconditions.checkNotNull(jobId));
        this.configuration = Preconditions.checkNotNull(configuration);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        JobBatchUpdateRequest that = (JobBatchUpdateRequest) o;
        return Objects.equals(requestFrom, that.requestFrom)
                && Objects.equals(reason, that.reason)
                && Objects.equals(requests, that.requests)
                && Objects.equals(configuration, that.configuration);
    }

    public List<JobUpdateRequestV2> getRequests() {
        return requests;
    }

    public String getReason() {
        return reason;
    }

    public String getRequestFrom() {
        return requestFrom;
    }

    public JobID getJobId() {
        return jobId;
    }

    public Map<String, String> getConfiguration() {
        return configuration;
    }

    // ---------------------------------------------------------------------------------
    // Static helper classes
    // ---------------------------------------------------------------------------------

    /** Json serializer for the {@link JobBatchUpdateRequest}. */
    public static final class Serializer extends StdSerializer<JobBatchUpdateRequest> {

        private static final long serialVersionUID = 1L;

        public Serializer() {
            super(JobBatchUpdateRequest.class);
        }

        @Override
        public void serialize(
                JobBatchUpdateRequest batchUpdateRequest,
                JsonGenerator jsonGenerator,
                SerializerProvider serializerProvider)
                throws IOException {
            jsonGenerator.writeStartObject();

            jsonGenerator.writeStringField(FIELD_NAME_UPDATE_REASON, batchUpdateRequest.reason);
            jsonGenerator.writeStringField(FIELD_NAME_REQUEST_FROM, batchUpdateRequest.requestFrom);
            jsonGenerator.writeStringField(
                    FIELD_NAME_REQUEST_JOB_ID, batchUpdateRequest.jobId.toString());
            jsonGenerator.writeObjectField(
                    FIELD_NAME_CONFIGURATION, batchUpdateRequest.getConfiguration());

            jsonGenerator.writeArrayFieldStart(FIELD_NAME_REQUESTS);
            for (JobUpdateRequestV2 request : batchUpdateRequest.requests) {
                jsonGenerator.writeStartObject();
                request.toJson(jsonGenerator);
                jsonGenerator.writeEndObject();
            }
            jsonGenerator.writeEndArray();
            jsonGenerator.writeEndObject();
        }
    }

    /** Json deserializer for the {@link JobBatchUpdateRequest}. */
    public static final class Deserializer extends StdDeserializer<JobBatchUpdateRequest> {

        private static final long serialVersionUID = 1L;

        public Deserializer() {
            super(JobBatchUpdateRequest.class);
        }

        @Override
        public JobBatchUpdateRequest deserialize(
                JsonParser jsonParser, DeserializationContext deserializationContext)
                throws IOException {
            JsonNode rootNode = jsonParser.readValueAsTree();
            ObjectMapper objectMapper = new ObjectMapper();

            String requestFrom = rootNode.get(FIELD_NAME_REQUEST_FROM).asText();
            String reason = rootNode.get(FIELD_NAME_UPDATE_REASON).asText();
            String jobId = rootNode.get(FIELD_NAME_REQUEST_JOB_ID).asText();
            Map<String, String> configuration =
                    objectMapper.convertValue(
                            rootNode.get(FIELD_NAME_CONFIGURATION),
                            new TypeReference<Map<String, String>>() {});

            List<JobUpdateRequestV2> requestList = new ArrayList<>();

            ArrayNode requestListNode = (ArrayNode) rootNode.get(FIELD_NAME_REQUESTS);
            for (JsonNode node : requestListNode) {
                String requestType = node.get(FIELD_NAME_UPDATE_TYPE).asText();
                if (requestType.equals(JobUpdateRequestType.RESCALE_JOB.name())) {
                    requestList.add(JobRescaleRequestV2.fromJson(node));
                } else if (requestType.equals(JobUpdateRequestType.UPDATE_CONFIG.name())) {
                    requestList.add(JobConfigUpdateRequestV2.fromJson(node));
                } else if (requestType.equals(JobUpdateRequestType.REPLACE_JOB.name())) {
                    requestList.add(JobReplaceRequest.fromJson(node));
                } else {
                    throw new IOException("Unknown job update request type: " + requestType);
                }
            }
            return new JobBatchUpdateRequest(
                    requestFrom, reason, requestList, jobId, configuration);
        }
    }
}
