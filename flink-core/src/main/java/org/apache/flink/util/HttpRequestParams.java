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

package org.apache.flink.util;

/** The {@link HttpUtils} use the http request params to control connect timeout etc. */
public class HttpRequestParams {
    private static final int DEFAULT_READ_TIMEOUT = 15000;
    private static final int DEFAULT_CONN_TIMEOUT = 10000;
    private static final String DEFAULT_REQUEST_PROPERTY = "application/json; charset=utf-8";
    private static final int RETRY_TIMES = 3;
    private static final int RETRY_WAIT = 500;

    private final int httpConnTimeout;
    private final int httpReadTimeout;
    private final String requestPropertyV;
    private final int retryTimes;
    private final int retryWait;

    public HttpRequestParams() {
        this(
                DEFAULT_CONN_TIMEOUT,
                DEFAULT_READ_TIMEOUT,
                DEFAULT_REQUEST_PROPERTY,
                RETRY_TIMES,
                RETRY_WAIT);
    }

    public HttpRequestParams(
            int httpConnTimeout,
            int httpReadTimeout,
            String requestPropertyV,
            int retryAll,
            int retryWait) {
        this.httpConnTimeout = httpConnTimeout;
        this.httpReadTimeout = httpReadTimeout;
        this.requestPropertyV = requestPropertyV;
        this.retryTimes = retryAll;
        this.retryWait = retryWait;
    }

    public int getHttpConnTimeout() {
        return httpConnTimeout;
    }

    public int getHttpReadTimeout() {
        return httpReadTimeout;
    }

    public String getRequestPropertyV() {
        return requestPropertyV;
    }

    public int getRetryTimes() {
        return retryTimes;
    }

    public int getRetryWait() {
        return retryWait;
    }
}
