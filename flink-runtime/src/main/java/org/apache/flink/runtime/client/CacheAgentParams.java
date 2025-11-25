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
import org.apache.flink.configuration.ConfigConstants;

import org.apache.flink.shaded.gson.com.google.gson.Gson;

import java.util.HashMap;
import java.util.Map;

/** The params of request to download file from cache-agent. */
public class CacheAgentParams {
    private final String requestUrl;

    private final String targetDir;

    private final String fileDigest;

    private final String fileName;

    private final CacheAgentOptions.LocalResourceVisibility visibility;

    private final CacheAgentOptions.LocalResourceType resourceType;

    private final CacheAgentOptions.StoreTYpe storeType;

    private static final String USER = System.getenv(ConfigConstants.ENV_HADOOP_USER_NAME);
    private static final String APP_ID = System.getenv(ConfigConstants.ENV_K8S_APP_ID);
    private static final String POD_NAME = System.getenv(ConfigConstants.ENV_K8S_POD_NAME);

    public static final String REQUEST_URL = "requestUrl";
    public static final String CHECKSUM = "checkSum";
    public static final String TARGET_DIR = "targetDir";
    public static final String LINK_NAME = "linkName";
    public static final String VISIBILITY = "visibility";
    public static final String RESOURCE_TYPE = "resourceType";
    public static final String STORE_TYPE = "storeType";
    public static final String KEY_USER = "user";
    public static final String KEY_APP_ID = "applicationId";
    public static final String KEY_POD_NAME = "podName";

    private static final Gson gson = new Gson();

    public CacheAgentParams(
            String requestUrl,
            String targetDir,
            String fileDigest,
            String fileName,
            CacheAgentOptions.LocalResourceVisibility visibility,
            CacheAgentOptions.LocalResourceType resourceType,
            CacheAgentOptions.StoreTYpe storeType) {
        this.requestUrl = requestUrl;
        this.targetDir = targetDir;
        this.fileDigest = fileDigest;
        this.fileName = fileName;
        this.visibility = visibility;
        this.resourceType = resourceType;
        this.storeType = storeType;
    }

    public String toParamsJson() {
        Map<String, Object> paramsMap = new HashMap<>();
        paramsMap.put(REQUEST_URL, this.requestUrl);
        paramsMap.put(CHECKSUM, this.fileDigest);
        paramsMap.put(LINK_NAME, this.fileName);
        paramsMap.put(TARGET_DIR, this.targetDir);
        paramsMap.put(VISIBILITY, this.visibility);
        paramsMap.put(RESOURCE_TYPE, this.resourceType);
        paramsMap.put(STORE_TYPE, this.storeType);
        paramsMap.put(KEY_USER, USER);
        paramsMap.put(KEY_APP_ID, APP_ID);
        paramsMap.put(KEY_POD_NAME, POD_NAME);
        return gson.toJson(paramsMap);
    }

    public String getTargetDir() {
        return targetDir;
    }

    public String getFileName() {
        return fileName;
    }
}
