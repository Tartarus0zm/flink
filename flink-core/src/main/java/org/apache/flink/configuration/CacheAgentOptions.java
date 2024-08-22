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

package org.apache.flink.configuration;

import static org.apache.flink.configuration.ConfigOptions.key;

/** Options of cache-agent component of k8s. */
public class CacheAgentOptions {
    public static final ConfigOption<Integer> HTTP_CONNECT_TIMEOUT =
            key("cache-agent.http.connect.timeout")
                    .intType()
                    .defaultValue(10 * 1000)
                    .withDescription("The timeout(ms) of send http request.");

    public static final ConfigOption<Integer> HTTP_READ_TIMEOUT =
            key("cache-agent.http.read.timeout")
                    .intType()
                    .defaultValue(30 * 1000)
                    .withDescription("The timeout(ms) of read http response.");

    public static final ConfigOption<Integer> HTTP_RETRY_TIMES =
            key("cache-agent.http.retry.times")
                    .intType()
                    .defaultValue(3)
                    .withDescription("The times of http request retry.");

    public static final ConfigOption<Integer> HTTP_RETRY_WAIT =
            key("cache-agent.http.retry.wait")
                    .intType()
                    .defaultValue(500)
                    .withDescription("The time(ms) of http request retry wait.");

    public static final ConfigOption<String> HTTP_REQUEST_PROPERTY =
            key("cache-agent.http.request.property")
                    .stringType()
                    .defaultValue("application/json")
                    .withDescription("The Content-Type of http request.");

    /** The address of kubernetes cache-agent which provide ability of cache files on node. */
    public static final ConfigOption<String> CACHE_AGENT_ADDRESS =
            key("cache-agent.storage.server.address")
                    .defaultValue("http://localhost:8686/download")
                    .withDescription(
                            "The address of kubernetes cache-agent which provide ability of cache files on node.");

    /** The config parameter defining the file of visibility. */
    public static final ConfigOption<CacheAgentOptions.LocalResourceVisibility> STORAGE_VISIBILITY =
            key("cache-agent.storage.file.visibility")
                    .defaultValue(CacheAgentOptions.LocalResourceVisibility.PUBLIC)
                    .withDescription("The config parameter defining the file of visibility");

    /**
     * The config parameter defining the file whether to decompress. The {@link
     * CacheAgentOptions.LocalResourceType#ARCHIVE} file be decompressed after downloading it.
     */
    public static final ConfigOption<CacheAgentOptions.LocalResourceType> STORAGE_RESOURCE_TYPE =
            key("cache-agent.storage.file.resource-type")
                    .defaultValue(CacheAgentOptions.LocalResourceType.FILE)
                    .withDescription(
                            "The config parameter defining the file whether to decompress. The "
                                    + CacheAgentOptions.LocalResourceType.ARCHIVE
                                    + " file be decompressed after downloading it");

    /** The retry times for the blob store get file from cache-agent. */
    public static final ConfigOption<Integer> CACHE_AGENT_GET_RETRY_TIMES =
            key("cache-agent.storage.get-retry-times")
                    .defaultValue(2)
                    .withDescription(
                            "The retry times for the blob store get file from cache-agent.");

    /** Default flag that cache-agent whether to download blob store file. */
    public static final ConfigOption<Boolean> BLOB_ENABLE =
            key("cache-agent.storage.blob.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Default flag that cache-agent whether to download blob store file.");

    /** The blob file visibility. */
    public enum LocalResourceVisibility {
        PUBLIC,
        PRIVATE,
        APPLICATION,
    }

    /** The blob file resource type. */
    public enum LocalResourceType {
        FILE,
        ARCHIVE,
    }

    /** The type of file to download from cache-agent. */
    public enum StoreTYpe {
        BLOBSTORE,
        HDFS,
    }
}
