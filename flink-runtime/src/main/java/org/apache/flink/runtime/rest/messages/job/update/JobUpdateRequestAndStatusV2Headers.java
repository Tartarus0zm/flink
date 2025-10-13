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

import org.apache.flink.runtime.rest.HttpMethodWrapper;
import org.apache.flink.runtime.rest.handler.job.update.JobUpdateRequestAndStatusV2Handler;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.RuntimeMessageHeaders;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

/** Message headers for the {@link JobUpdateRequestAndStatusV2Handler}. */
public class JobUpdateRequestAndStatusV2Headers
        implements RuntimeMessageHeaders<
                EmptyRequestBody, JobUpdateRequestAndStatusV2, JobUpdateStatusMessageParametersV2> {

    private static final JobUpdateRequestAndStatusV2Headers INSTANCE =
            new JobUpdateRequestAndStatusV2Headers();

    private static final String URL = "/update/request";

    private JobUpdateRequestAndStatusV2Headers() {}

    public static JobUpdateRequestAndStatusV2Headers getInstance() {
        return INSTANCE;
    }

    @Override
    public Class<EmptyRequestBody> getRequestClass() {
        return EmptyRequestBody.class;
    }

    @Override
    public Class<JobUpdateRequestAndStatusV2> getResponseClass() {
        return JobUpdateRequestAndStatusV2.class;
    }

    @Override
    public HttpResponseStatus getResponseStatusCode() {
        return HttpResponseStatus.OK;
    }

    @Override
    public String getDescription() {
        return "Get the updating response of a job by a specified requestId.";
    }

    @Override
    public JobUpdateStatusMessageParametersV2 getUnresolvedMessageParameters() {
        return new JobUpdateStatusMessageParametersV2();
    }

    @Override
    public HttpMethodWrapper getHttpMethod() {
        return HttpMethodWrapper.GET;
    }

    @Override
    public String getTargetRestEndpointURL() {
        return URL;
    }
}
