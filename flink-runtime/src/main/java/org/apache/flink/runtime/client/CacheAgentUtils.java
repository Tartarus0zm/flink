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

package org.apache.flink.runtime.client;

import org.apache.flink.configuration.CacheAgentOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.HttpRequestParams;
import org.apache.flink.util.HttpUtils;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** The utils of download hdfs/blob file from kubernetes cache-agent. */
public class CacheAgentUtils {
    private static final Logger LOG = LoggerFactory.getLogger(CacheAgentUtils.class);
    private static final AtomicReference<HttpRequestParams> cacheAgentHttpParams =
            new AtomicReference<>();

    public static File downloadFileFromCacheAgent(
            CacheAgentParams cacheAgentParams, Configuration flinkConfig)
            throws InterruptedException {
        checkNotNull(cacheAgentParams, "Must deliver parameter KubernetesCacheAgentParams");
        checkNotNull(flinkConfig, "flink config can't be null");

        File localfile = new File(cacheAgentParams.getTargetDir(), cacheAgentParams.getFileName());

        if (localfile.exists()) {
            LOG.info("Other task already download file {}", localfile.getAbsoluteFile());
            return localfile;
        } else if (!localfile.getParentFile().exists()) {
            Preconditions.checkState(localfile.mkdirs());
        }

        String paramsJson = cacheAgentParams.toParamsJson();
        LOG.info("Request cache-agent params are {}", paramsJson);

        String response =
                HttpUtils.sendPost(
                        flinkConfig.getString(CacheAgentOptions.CACHE_AGENT_ADDRESS),
                        paramsJson,
                        getCacheAgentParams(flinkConfig));
        LOG.info(
                "Download file {} with response: {} from cache-agent",
                localfile.getAbsoluteFile(),
                response);
        return localfile;
    }

    public static HttpRequestParams getCacheAgentParams(Configuration configuration) {
        if (cacheAgentHttpParams.get() != null) {
            return cacheAgentHttpParams.get();
        }
        cacheAgentHttpParams.compareAndSet(
                null,
                new HttpRequestParams(
                        configuration.getInteger(CacheAgentOptions.HTTP_CONNECT_TIMEOUT),
                        configuration.getInteger(CacheAgentOptions.HTTP_READ_TIMEOUT),
                        configuration.getString(CacheAgentOptions.HTTP_REQUEST_PROPERTY),
                        configuration.getInteger(CacheAgentOptions.HTTP_RETRY_TIMES),
                        configuration.getInteger(CacheAgentOptions.HTTP_RETRY_WAIT)));
        checkNotNull(cacheAgentHttpParams.get());
        return cacheAgentHttpParams.get();
    }
}
