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

package org.apache.flink.runtime;

import org.apache.flink.util.KwaiConstants;

import org.apache.flink.shaded.gson.com.google.gson.annotations.SerializedName;

import java.io.Serializable;
import java.util.Map;

/**
 * Include job failure info and checkpoint failure info which need to be sent to kafka topic for
 * future analysis.
 */
public class JobExceptionInfo implements Serializable {
    private final String cluster;
    private final String queue;
    private final String appName;
    private final String appId;

    @SerializedName("job_id")
    private final String jobId; // this field should transfer to job_id in json

    private long timestamp;
    private String host;
    private String taskmanagerId;
    // The first failed task. If the remote taskmanager is lost, then host and taskmanagerId will be
    // its.
    private String failedTask;
    private String jobException;

    private long checkpointId;
    private String checkpointFailureReason;
    private String checkpointException;
    private static final Map<String, String> env = System.getenv();

    public JobExceptionInfo(String jobId) {
        // The cluster is like flink_lt, zey-realtime, pg-realtime and so on.
        this.cluster = getOrDefault(KwaiConstants.ENV_KUAISHOU_BIGDATA_CLUSTERNAME);
        this.queue = getOrDefault(KwaiConstants.ENV_KUAISHOU_QUEUE);
        this.appName = getOrDefault(KwaiConstants.ENV_KUAISHOU_APP_NAME);
        this.appId = getOrDefault(KwaiConstants.ENV_KUAISHOU_APP_ID);
        this.jobId = jobId;
    }

    private String getOrDefault(String key) {
        return env.getOrDefault(key, "");
    }

    public void resetJobInfo(
            String host,
            String taskmanagerId,
            String taskNameWithSubtask,
            String jobException,
            long checkpointId,
            String checkpointFailureReason,
            String checkpointException) {
        this.timestamp = System.currentTimeMillis();
        this.host = host;
        this.taskmanagerId = taskmanagerId;
        this.failedTask = taskNameWithSubtask;
        this.jobException = jobException;
        this.checkpointId = checkpointId;
        this.checkpointFailureReason = checkpointFailureReason;
        this.checkpointException = checkpointException;
    }
}
