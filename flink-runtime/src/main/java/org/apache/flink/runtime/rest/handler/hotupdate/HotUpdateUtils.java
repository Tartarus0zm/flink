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

package org.apache.flink.runtime.rest.handler.hotupdate;

import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.util.InstantiationUtil;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;

/** Utils for hot update configuration. */
public class HotUpdateUtils {
    /**
     * A key for an internal config option (intentionally prefixed with $internal to make this
     * explicit), that we'll serialize the hot update configs into, when writing it to {@link
     * JobGraph}.
     */
    public static final String JOB_HOT_UPDATE_CONFIGS_KEY = "$internal.job-hot-update-configs";

    // The prefix indicates that the conf is used by user.
    public static final String DEFAULT_DYNAMIC_CONF_PREFIX = "dynamic.conf";

    public static boolean isUserConfig(String key) {
        return key != null && key.startsWith(DEFAULT_DYNAMIC_CONF_PREFIX);
    }

    public static boolean shouldPersist(String key) {
        return isUserConfig(key)
                || HotUpdateType.ENABLE_CHECKPOINT.getName().equals(key)
                || HotUpdateType.PARALLELISM.getName().equals(key);
    }

    /**
     * Write hot update configs into the configuration of a given {@link JobGraph}.
     *
     * @param jobGraph job graph to write requirements to
     * @param configs hot update configs
     * @throws IOException in case we're not able to serialize requirements into the configuration
     */
    public static void writeToJobGraph(JobGraph jobGraph, Map<String, String> configs)
            throws IOException {
        InstantiationUtil.writeObjectToConfig(
                configs, jobGraph.getJobConfiguration(), JOB_HOT_UPDATE_CONFIGS_KEY);
    }

    /**
     * Read hot update configs from the configuration of a given {@link JobGraph}.
     *
     * @param jobGraph job graph to read configs from
     */
    public static Optional<Map<String, String>> readFromJobGraph(JobGraph jobGraph) {
        try {
            return Optional.ofNullable(
                    InstantiationUtil.readObjectFromConfig(
                            jobGraph.getJobConfiguration(),
                            JOB_HOT_UPDATE_CONFIGS_KEY,
                            HotUpdateUtils.class.getClassLoader()));
        } catch (ClassNotFoundException | IOException e) {
            throw new RuntimeException(
                    "Unable to deserialize hot update configs due to missing classes. This might happen when the JobGraph was written from a different Flink version.",
                    e);
        }
    }
}
