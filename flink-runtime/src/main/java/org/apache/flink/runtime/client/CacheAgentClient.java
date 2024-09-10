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
import org.apache.flink.runtime.blob.CacheAgentBlobKey;
import org.apache.flink.util.HttpRequestParams;
import org.apache.flink.util.HttpUtils;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** The utils of download hdfs/blob file from kubernetes cache-agent. */
public class CacheAgentClient {
    private static final Logger LOG = LoggerFactory.getLogger(CacheAgentClient.class);
    private final String cacheAgentAddress;
    private final HttpRequestParams cacheAgentHttpParams;
    private final int blobGetRetryTimes;
    private final CacheAgentOptions.StoreTYpe storeType;
    private static final CacheAgentOptions.LocalResourceVisibility VISIBILITY =
            CacheAgentOptions.LocalResourceVisibility.PUBLIC;
    private static final CacheAgentOptions.LocalResourceType RESOURCE_TYPE =
            CacheAgentOptions.LocalResourceType.FILE;

    private static final AtomicReference<CacheAgentClient> CACHE_AGENT_CLIENT_REFERENCE =
            new AtomicReference<>();

    public static CacheAgentClient getCacheAgentClient(Configuration configuration) {
        if (CACHE_AGENT_CLIENT_REFERENCE.get() == null) {
            CACHE_AGENT_CLIENT_REFERENCE.compareAndSet(null, new CacheAgentClient(configuration));
        }

        return checkNotNull(CACHE_AGENT_CLIENT_REFERENCE.get());
    }

    private CacheAgentClient(Configuration configuration) {
        this.cacheAgentAddress = configuration.getString(CacheAgentOptions.CACHE_AGENT_ADDRESS);
        this.cacheAgentHttpParams =
                new HttpRequestParams(
                        configuration.getInteger(CacheAgentOptions.HTTP_CONNECT_TIMEOUT),
                        configuration.getInteger(CacheAgentOptions.HTTP_READ_TIMEOUT),
                        configuration.getString(CacheAgentOptions.HTTP_REQUEST_PROPERTY),
                        configuration.getInteger(CacheAgentOptions.HTTP_RETRY_TIMES),
                        configuration.getInteger(CacheAgentOptions.HTTP_RETRY_WAIT));
        this.blobGetRetryTimes =
                configuration.getInteger(CacheAgentOptions.CACHE_AGENT_GET_RETRY_TIMES);
        this.storeType =
                CacheAgentUtils.isEnableKwaiBlobStore(configuration)
                        ? CacheAgentOptions.StoreTYpe.BLOBSTORE
                        : CacheAgentOptions.StoreTYpe.HDFS;
    }

    public boolean getFileFromCacheAgent(File toFile, CacheAgentBlobKey cacheAgentBlobKey) {
        if (toFile.exists()) {
            LOG.info("Other task already download file {}", toFile.getAbsoluteFile());
            return true;
        } else if (!toFile.getParentFile().exists()) {
            Preconditions.checkState(
                    toFile.getParentFile().mkdirs() || toFile.getParentFile().exists());
        }

        CacheAgentParams params =
                new CacheAgentParams(
                        cacheAgentBlobKey.getRemoteFilePath(),
                        toFile.getParent(),
                        cacheAgentBlobKey.getHashString(),
                        toFile.getName(),
                        VISIBILITY,
                        RESOURCE_TYPE,
                        storeType);
        for (int i = 0; i < blobGetRetryTimes; i++) {
            try {
                File file = downloadFileFromCacheAgent(params);
                if (file.exists()) {
                    LOG.info("Get the blob file {} from cache-agent success", toFile);
                    return true;
                }
            } catch (Exception e) {
                LOG.error(
                        "Failed to download file from cache-agent. file {}, params {}",
                        toFile,
                        params.toParamsJson(),
                        e);
            }
        }
        throw new RuntimeException(
                String.format(
                        "Download %s failed from cache-agent with params %s",
                        toFile, params.toParamsJson()));
    }

    private File downloadFileFromCacheAgent(CacheAgentParams cacheAgentParams)
            throws InterruptedException {
        checkNotNull(cacheAgentParams, "Must deliver parameter KubernetesCacheAgentParams");

        File localfile = new File(cacheAgentParams.getTargetDir(), cacheAgentParams.getFileName());
        String paramsJson = cacheAgentParams.toParamsJson();
        LOG.info("Request cache-agent params are {}", paramsJson);
        String response = HttpUtils.sendPost(cacheAgentAddress, paramsJson, cacheAgentHttpParams);
        LOG.info(
                "Download file {} with response: {} from cache-agent",
                localfile.getAbsoluteFile(),
                response);
        return localfile;
    }
}
