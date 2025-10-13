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

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.Objects;

/** Base request body and response body collection for updating job. */
public class JobUpdateHistoryV2 implements ResponseBody {

    public static final String FIELD_NAME_JOB_UPDATE_REQUESTS = "update-requests";

    @JsonProperty(FIELD_NAME_JOB_UPDATE_REQUESTS)
    private final List<JobUpdateRequestAndStatusV2> jobUpdateRequests;

    @JsonCreator
    public JobUpdateHistoryV2(
            @JsonProperty(FIELD_NAME_JOB_UPDATE_REQUESTS)
                    List<JobUpdateRequestAndStatusV2> jobUpdateRequests) {
        this.jobUpdateRequests = jobUpdateRequests;
    }

    @JsonIgnore
    public List<JobUpdateRequestAndStatusV2> getJobUpdateRequests() {
        return jobUpdateRequests;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        JobUpdateHistoryV2 that = (JobUpdateHistoryV2) o;
        return Objects.equals(jobUpdateRequests, that.jobUpdateRequests);
    }
}
