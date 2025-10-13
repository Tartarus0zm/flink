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

package org.apache.flink.runtime.update;

import org.apache.flink.runtime.jobmaster.JobUpdateRequestRejectionException;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestStatus;

import javax.annotation.Nullable;

import java.io.Serializable;

/** Containing a requestId and the update request status and rejection messages. */
public class JobUpdateRequestResult implements Serializable {

    private static final long serialVersionUID = 1L;

    private final int requestId;

    private final JobUpdateRequestStatus status;

    @Nullable private JobUpdateRequestRejectionException exception;

    public JobUpdateRequestResult(int requestId, JobUpdateRequestStatus status) {
        this.requestId = requestId;
        this.status = status;
    }

    public JobUpdateRequestResult(
            int requestId,
            JobUpdateRequestStatus status,
            @Nullable JobUpdateRequestRejectionException exception) {
        this.requestId = requestId;
        this.status = status;
        this.exception = exception;
    }

    public int getRequestId() {
        return requestId;
    }

    public JobUpdateRequestStatus getStatus() {
        return status;
    }

    @Nullable
    public JobUpdateRequestRejectionException getException() {
        return exception;
    }
}
