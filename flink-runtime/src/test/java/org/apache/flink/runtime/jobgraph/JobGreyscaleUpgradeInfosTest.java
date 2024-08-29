/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.flink.runtime.jobgraph;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests of the {@link JobGreyscaleUpgradeInfos}. */
class JobGreyscaleUpgradeInfosTest {
    @Test
    void testWriteToJobGraph() throws Exception {
        final JobGreyscaleUpgradeInfos origin = new JobGreyscaleUpgradeInfos();
        final String version = "1";
        final JobVertexID jobVertexID = new JobVertexID();
        final String userJar = "abc.jar";
        origin.updateJobInfos(
                version,
                Collections.singletonMap(jobVertexID, Collections.singletonList(1)),
                Collections.emptyMap(),
                userJar);

        final JobGraph jobGraph = JobGraphBuilder.newStreamingJobGraphBuilder().build();

        JobGreyscaleUpgradeInfos.writeToJobGraph(jobGraph, origin);

        final Optional<JobGreyscaleUpgradeInfos> recover =
                JobGreyscaleUpgradeInfos.readFromJobGraph(jobGraph);
        assertThat(recover).isPresent();
        assertThat(recover.get().getUpgradeInfosOfVertex(jobVertexID)).isNotEmpty();
        assertThat(recover.get().getUpgradeInfosOfVertex(jobVertexID).get(1)).isNotNull();
        assertThat(recover.get().getUpgradeInfosOfVertex(jobVertexID).get(1).getVersion())
                .isEqualTo(version);
        assertThat(recover.get().getUpgradeInfosOfVertex(jobVertexID).get(1).getConfigs())
                .isEmpty();
        assertThat(recover.get().getUpgradeInfosOfVertex(jobVertexID).get(1).getUserJar())
                .isEqualTo(userJar);
    }
}
