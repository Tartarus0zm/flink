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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.runtime.rest.messages.ResponseBody;
import org.apache.flink.runtime.rest.util.RestMapperUtils;
import org.apache.flink.runtime.update.FailureSeverity;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationContext;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.SerializerProvider;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonSerialize;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ser.std.StdSerializer;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Objects;

/** Response body for updating job. */
@JsonSerialize(using = JobUpdateRequestAndStatusV2.Serializer.class)
@JsonDeserialize(using = JobUpdateRequestAndStatusV2.Deserializer.class)
public class JobUpdateRequestAndStatusV2 implements ResponseBody {

    public static final String FIELD_NAME_UPDATE_REQUEST = "update-request";

    public static final String FIELD_NAME_REQUEST_TIMESTAMP = "timestamp";

    public static final String FIELD_NAME_FAILURE_CAUSE = "failure-cause";

    public static final String FIELD_NAME_FAILURE_SEVERITY = "failure-severity";

    public static final String FIELD_NAME_UPDATE_STATUS = "status";

    public static final String FIELD_NAME_REQUEST_ID = "request-id";

    public static final String FIELD_NAME_JOB_UPDATE_DURATION = "job-update-duration";

    public static final String FIELD_NAME_JOB_DOWNTIME_DURATION = "job-downtime-duration";

    private final JobBatchUpdateRequest jobUpdateRequest;

    private final Long timestamp;

    @Nullable private final String failureCause;

    private final FailureSeverity failureSeverity;

    private final String status;

    private final Integer requestId;

    private final long jobUpdateDuration;

    private final long jobDowntimeDuration;

    @JsonCreator
    public JobUpdateRequestAndStatusV2(
            JobBatchUpdateRequest jobUpdateRequest,
            Long timestamp,
            @Nullable String failureCause,
            @Nullable String status,
            Integer requestId,
            long jobUpdateDuration,
            FailureSeverity failureSeverity,
            long jobDowntimeDuration) {
        this.jobUpdateRequest = jobUpdateRequest;
        this.timestamp = timestamp;
        this.failureCause = failureCause;
        this.status = status;
        this.requestId = requestId;
        this.jobUpdateDuration = jobUpdateDuration;
        this.jobDowntimeDuration = jobDowntimeDuration;
        this.failureSeverity = failureSeverity;
    }

    @Nullable
    public String getFailureCause() {
        return failureCause;
    }

    public String getStatus() {
        return status;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public int getRequestId() {
        return requestId;
    }

    public JobBatchUpdateRequest getJobBatchUpdateRequest() {
        return jobUpdateRequest;
    }

    public long getJobUpdateDuration() {
        return jobUpdateDuration;
    }

    public long getJobDowntimeDuration() {
        return jobDowntimeDuration;
    }

    @VisibleForTesting
    public FailureSeverity getFailureSeverity() {
        return failureSeverity;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        JobUpdateRequestAndStatusV2 that = (JobUpdateRequestAndStatusV2) o;

        return Objects.equals(failureCause, that.failureCause)
                && Objects.equals(requestId, that.requestId)
                && Objects.equals(timestamp, that.timestamp)
                && Objects.equals(status, that.status)
                && Objects.equals(jobUpdateRequest, that.jobUpdateRequest)
                && Objects.equals(failureSeverity, that.failureSeverity)
                && Objects.equals(jobUpdateDuration, that.jobUpdateDuration)
                && Objects.equals(jobDowntimeDuration, that.jobDowntimeDuration);
    }

    /** Json serializer for the {@link JobUpdateRequestAndStatusV2}. */
    public static final class Serializer extends StdSerializer<JobUpdateRequestAndStatusV2> {

        private static final long serialVersionUID = 1L;

        public Serializer() {
            super(JobUpdateRequestAndStatusV2.class);
        }

        @Override
        public void serialize(
                JobUpdateRequestAndStatusV2 requestAndStatus,
                JsonGenerator jsonGenerator,
                SerializerProvider serializerProvider)
                throws IOException {
            jsonGenerator.writeStartObject();

            jsonGenerator.writeNumberField(
                    FIELD_NAME_REQUEST_TIMESTAMP, requestAndStatus.timestamp);
            jsonGenerator.writeStringField(FIELD_NAME_FAILURE_CAUSE, requestAndStatus.failureCause);
            jsonGenerator.writeStringField(
                    FIELD_NAME_FAILURE_SEVERITY, requestAndStatus.failureSeverity.name());
            jsonGenerator.writeStringField(FIELD_NAME_UPDATE_STATUS, requestAndStatus.status);
            jsonGenerator.writeNumberField(FIELD_NAME_REQUEST_ID, requestAndStatus.requestId);
            jsonGenerator.writeNumberField(
                    FIELD_NAME_JOB_UPDATE_DURATION, requestAndStatus.jobUpdateDuration);
            jsonGenerator.writeNumberField(
                    FIELD_NAME_JOB_DOWNTIME_DURATION, requestAndStatus.jobDowntimeDuration);
            jsonGenerator.writeObjectField(
                    FIELD_NAME_UPDATE_REQUEST, requestAndStatus.getJobBatchUpdateRequest());
            jsonGenerator.writeEndObject();
        }
    }

    /** Json deserializer for the {@link JobUpdateRequestAndStatusV2}. */
    public static final class Deserializer extends StdDeserializer<JobUpdateRequestAndStatusV2> {

        private static final long serialVersionUID = 1L;

        public Deserializer() {
            super(JobUpdateRequestAndStatusV2.class);
        }

        @Override
        public JobUpdateRequestAndStatusV2 deserialize(
                JsonParser jsonParser, DeserializationContext deserializationContext)
                throws IOException {
            JsonNode rootNode = jsonParser.readValueAsTree();

            long timeStamp = rootNode.get(FIELD_NAME_REQUEST_TIMESTAMP).asLong();
            String failureCause =
                    rootNode.has(FIELD_NAME_FAILURE_CAUSE)
                            ? rootNode.get(FIELD_NAME_FAILURE_CAUSE).textValue()
                            : null;
            FailureSeverity severity =
                    Enum.valueOf(
                            FailureSeverity.class,
                            rootNode.get(FIELD_NAME_FAILURE_SEVERITY).asText());
            String status = rootNode.get(FIELD_NAME_UPDATE_STATUS).asText();
            int requestId = rootNode.get(FIELD_NAME_REQUEST_ID).asInt();
            long updateDuration = rootNode.get(FIELD_NAME_JOB_UPDATE_DURATION).asLong();
            long downtimeDuration = rootNode.get(FIELD_NAME_JOB_DOWNTIME_DURATION).asLong();
            JobBatchUpdateRequest request =
                    RestMapperUtils.getStrictObjectMapper()
                            .treeToValue(
                                    rootNode.get(FIELD_NAME_UPDATE_REQUEST),
                                    JobBatchUpdateRequest.class);
            return new JobUpdateRequestAndStatusV2(
                    request,
                    timeStamp,
                    failureCause,
                    status,
                    requestId,
                    updateDuration,
                    severity,
                    downtimeDuration);
        }
    }
}
