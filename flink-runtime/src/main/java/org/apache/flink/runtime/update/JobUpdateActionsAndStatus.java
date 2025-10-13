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

import javax.annotation.Nullable;

import java.io.Serializable;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** Containing a jobUpdateActions and the status, requestId and timestamp of jobUpdateActions. */
public class JobUpdateActionsAndStatus implements Serializable {

    private static final long serialVersionUID = 1L;

    private final JobUpdateActions jobUpdateActions;

    private final long timestamp;
    private final int requestId;
    @Nullable private Throwable failure;
    private FailureSeverity severity = FailureSeverity.NONE;
    private JobUpdateStatus status;
    private long jobUpdateDuration;

    private long jobDowntimeDuration = -1L;

    public JobUpdateActionsAndStatus(JobUpdateActions jobUpdateActions, int requestId) {
        this.jobUpdateActions = checkNotNull(jobUpdateActions);
        this.timestamp = System.currentTimeMillis();
        this.status = JobUpdateStatus.IN_PROGRESS;
        this.requestId = requestId;
    }

    public JobUpdateActions getJobUpdateActions() {
        return jobUpdateActions;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Nullable
    public Throwable getFailure() {
        return failure;
    }

    public FailureSeverity getFailureSeverity() {
        return severity;
    }

    public JobUpdateStatus getStatus() {
        return status;
    }

    public void setStatus(JobUpdateStatus status) {
        this.status = status;
    }

    public int getRequestId() {
        return requestId;
    }

    public void setFailure(Throwable failure, FailureSeverity severity) {
        this.failure = failure;
        this.severity = severity;
    }

    public long getJobUpdateDuration() {
        return jobUpdateDuration;
    }

    public void setJobUpdateDuration(long jobUpdateDuration) {
        this.jobUpdateDuration = jobUpdateDuration;
    }

    public long getJobDowntimeDuration() {
        return jobDowntimeDuration;
    }

    public void setJobDowntimeDuration(long jobDowntimeDuration) {
        this.jobDowntimeDuration = jobDowntimeDuration;
    }
}
