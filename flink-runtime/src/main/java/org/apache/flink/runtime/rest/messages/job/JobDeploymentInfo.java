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

import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.ResponseBody;
import org.apache.flink.runtime.rest.messages.json.JobVertexIDKeyDeserializer;
import org.apache.flink.runtime.rest.messages.json.JobVertexIDKeySerializer;
import org.apache.flink.runtime.rest.messages.json.ResourceIDDeserializer;
import org.apache.flink.runtime.rest.messages.json.ResourceIDSerializer;
import org.apache.flink.util.Preconditions;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonSerialize;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Deployment info about a job. */
public class JobDeploymentInfo implements ResponseBody {
    public static final String FIELD_NAME_ALLOCATION_INFOS = "allocationInfos";

    @JsonProperty(FIELD_NAME_ALLOCATION_INFOS)
    private final Collection<TaskManagerAllocationInfo> allocationInfos;

    @JsonCreator
    public JobDeploymentInfo(
            @JsonProperty(FIELD_NAME_ALLOCATION_INFOS)
                    Collection<TaskManagerAllocationInfo> allocationInfos) {
        this.allocationInfos = Preconditions.checkNotNull(allocationInfos);
    }

    @JsonIgnore
    public Collection<TaskManagerAllocationInfo> getAllocationInfos() {
        return allocationInfos;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        JobDeploymentInfo that = (JobDeploymentInfo) o;
        return Objects.equals(allocationInfos, that.allocationInfos);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(allocationInfos);
    }

    /** Task allocation details of a TaskManager. */
    public static final class TaskManagerAllocationInfo implements ResponseBody {

        public static final String FIELD_NAME_RESOURCE_ID = "id";

        public static final String FIELD_NAME_TASKS = "tasks";

        @JsonProperty(FIELD_NAME_RESOURCE_ID)
        @JsonSerialize(using = ResourceIDSerializer.class)
        private final ResourceID resourceId;

        @JsonProperty(FIELD_NAME_TASKS)
        @JsonSerialize(keyUsing = JobVertexIDKeySerializer.class)
        private final Map<JobVertexID, List<Integer>> tasks;

        @JsonCreator
        public TaskManagerAllocationInfo(
                @JsonDeserialize(using = ResourceIDDeserializer.class)
                        @JsonProperty(FIELD_NAME_RESOURCE_ID)
                        ResourceID resourceId,
                @JsonDeserialize(keyUsing = JobVertexIDKeyDeserializer.class)
                        @JsonProperty(FIELD_NAME_TASKS)
                        Map<JobVertexID, List<Integer>> tasks) {
            this.resourceId = Preconditions.checkNotNull(resourceId);
            this.tasks = Preconditions.checkNotNull(tasks);
        }

        @JsonIgnore
        public Map<JobVertexID, List<Integer>> getTasks() {
            return tasks;
        }

        @JsonIgnore
        public ResourceID getResourceId() {
            return resourceId;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            TaskManagerAllocationInfo that = (TaskManagerAllocationInfo) o;
            return Objects.equals(resourceId, that.resourceId) && Objects.equals(tasks, that.tasks);
        }

        @Override
        public int hashCode() {
            return Objects.hash(resourceId, tasks);
        }
    }
}
