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

package org.apache.flink.runtime.rest.messages.job;

import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.RequestBody;
import org.apache.flink.runtime.rest.messages.json.JobVertexIDKeyDeserializer;
import org.apache.flink.runtime.rest.messages.json.JobVertexIDKeySerializer;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonSerialize;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/** {@link RequestBody} to trigger greyscale upgrade. */
public class GreyscaleUpgradeRequestBody implements RequestBody {
    public static final String FIELD_NAME_TASKS = "tasks";
    public static final String FIELD_NAME_USER_JAR = "userJar";
    public static final String FIELD_NAME_CONFIGS = "configs";
    public static final String FIELD_NAME_VERSION = "version";

    @JsonProperty(FIELD_NAME_TASKS)
    @JsonSerialize(keyUsing = JobVertexIDKeySerializer.class)
    public final Map<JobVertexID, List<Integer>> tasks;

    @JsonProperty(FIELD_NAME_USER_JAR)
    public final String userJar;

    @JsonProperty(FIELD_NAME_CONFIGS)
    public final Map<String, String> configs;

    @JsonProperty(FIELD_NAME_VERSION)
    public final String version;

    @JsonCreator
    public GreyscaleUpgradeRequestBody(
            @JsonProperty(FIELD_NAME_TASKS)
                    @JsonDeserialize(keyUsing = JobVertexIDKeyDeserializer.class)
                    Map<JobVertexID, List<Integer>> tasks,
            @JsonProperty(FIELD_NAME_USER_JAR) String userJar,
            @JsonProperty(FIELD_NAME_CONFIGS) Map<String, String> configs,
            @JsonProperty(FIELD_NAME_VERSION) String version) {
        this.tasks = tasks;
        this.userJar = userJar;
        this.configs = configs;
        this.version = version;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        GreyscaleUpgradeRequestBody that = (GreyscaleUpgradeRequestBody) o;
        return Objects.equals(tasks, that.tasks)
                && Objects.equals(userJar, that.userJar)
                && Objects.equals(configs, that.configs)
                && Objects.equals(version, that.version);
    }

    @Override
    public int hashCode() {
        return Objects.hash(tasks, userJar, configs, version);
    }
}
