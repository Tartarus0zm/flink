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
import org.apache.flink.runtime.blob.BlobKey;
import org.apache.flink.runtime.util.HDFSUtils;
import org.apache.flink.util.KubernetesCommonUtils;

/** Utility methods for cache-agent on k8s. */
public class CacheAgentUtils {

    public static boolean isEnableKwaiBlobStore(Configuration flinkConfig) {
        return KubernetesCommonUtils.isKubernetesExecutionMode(flinkConfig)
                && flinkConfig.getBoolean(CacheAgentOptions.BLOB_ENABLE);
    }

    public static BlobKey extractCacheAgentBlobKey(
            String pathAndChecksum, Configuration configuration) {
        String[] splits = pathAndChecksum.split(BlobKey.BLOB_FILE_NAME_SPLITTER);
        return isEnableKwaiBlobStore(configuration)
                ? BlobKey.createKey(splits[1], splits[0])
                : BlobKey.createKey(
                        HDFSUtils.getHDFSFileCheckSum(pathAndChecksum, configuration),
                        pathAndChecksum);
    }
}
