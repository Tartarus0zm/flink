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
import org.apache.flink.runtime.rest.messages.RestResponseMarshallingTestBase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** Tests (un)marshalling of the {@link JobDeploymentInfo}. */
public class JobDeploymentInfoTest extends RestResponseMarshallingTestBase<JobDeploymentInfo> {
    @Override
    protected Class<JobDeploymentInfo> getTestResponseClass() {
        return JobDeploymentInfo.class;
    }

    @Override
    protected JobDeploymentInfo getTestResponseInstance() throws Exception {
        List<JobDeploymentInfo.TaskManagerAllocationInfo> allocationInfos = new ArrayList<>();

        allocationInfos.add(
                new JobDeploymentInfo.TaskManagerAllocationInfo(
                        new ResourceID("abc"),
                        Collections.singletonMap(new JobVertexID(), Arrays.asList(0, 1, 2))));
        allocationInfos.add(
                new JobDeploymentInfo.TaskManagerAllocationInfo(
                        new ResourceID("def"),
                        Collections.singletonMap(new JobVertexID(), Arrays.asList(3, 4, 5))));
        return new JobDeploymentInfo(allocationInfos);
    }
}
