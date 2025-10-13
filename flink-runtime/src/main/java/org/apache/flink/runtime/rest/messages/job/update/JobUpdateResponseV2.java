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

import org.apache.flink.runtime.rest.messages.ResponseBody;
import org.apache.flink.runtime.update.JobUpdateRequestRejectionType;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Objects;

/** Response to the updating a job. */
public class JobUpdateResponseV2 implements ResponseBody {

    private static final String FIELD_NAME_REQUEST_ID = "request-id";

    private static final String FIELD_NAME_REQUEST_STATUS = "request-status";
    private static final String FIELD_NAME_REJECTION_REASON = "rejection-reason";
    private static final String FIELD_NAME_REJECTION_CAUSE = "rejection-cause";

    @JsonProperty(FIELD_NAME_REQUEST_ID)
    private final int requestId;

    @JsonProperty(FIELD_NAME_REQUEST_STATUS)
    private final JobUpdateRequestStatus requestStatus;

    @JsonProperty(FIELD_NAME_REJECTION_REASON)
    private final JobUpdateRequestRejectionType rejectionReason;

    @JsonProperty(FIELD_NAME_REJECTION_CAUSE)
    private final String rejectionCause;

    @JsonCreator
    public JobUpdateResponseV2(
            @JsonProperty(FIELD_NAME_REQUEST_ID) int requestId,
            @JsonProperty(FIELD_NAME_REQUEST_STATUS) JobUpdateRequestStatus requestStatus,
            @JsonProperty(FIELD_NAME_REJECTION_REASON)
                    JobUpdateRequestRejectionType rejectionReason,
            @JsonProperty(FIELD_NAME_REJECTION_CAUSE) String rejectionCause) {
        this.requestId = requestId;
        this.requestStatus = requestStatus;
        this.rejectionReason = rejectionReason;
        this.rejectionCause = rejectionCause;
    }

    public int getRequestId() {
        return requestId;
    }

    public JobUpdateRequestStatus getRequestStatus() {
        return requestStatus;
    }

    public JobUpdateRequestRejectionType getRejectionReason() {
        return rejectionReason;
    }

    public String getRejectionCause() {
        return rejectionCause;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        JobUpdateResponseV2 response = (JobUpdateResponseV2) o;
        return requestId == response.requestId
                && requestStatus == response.requestStatus
                && rejectionReason == response.rejectionReason
                && Objects.equals(rejectionCause, response.rejectionCause);
    }
}
