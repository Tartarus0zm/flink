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

package org.apache.flink.runtime.update;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphBuilder;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.update.action.JobRescaleAction;
import org.apache.flink.util.FlinkException;

import org.junit.Before;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashSet;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/** Tests for {@link JobRescaleAction}. */
public class JobRescaleActionTest {

    private JobGraph jobGraph;

    @Before
    public void setup() throws Exception {
        // build three node JobGraph
        JobVertex vertex1 = new JobVertex("vertex1");
        JobVertex vertex2 = new JobVertex("vertex2");
        JobVertex vertex3 = new JobVertex("vertex3");
        vertex1.setParallelism(1);
        vertex2.setParallelism(1);
        vertex3.setParallelism(1);
        this.jobGraph =
                JobGraphBuilder.newStreamingJobGraphBuilder()
                        .addJobVertices(Arrays.asList(vertex1, vertex2, vertex3))
                        .setExecutionConfig(new ExecutionConfig())
                        .build();
    }

    @Test
    public void testRescalingJob() throws Exception {
        Iterable<JobVertex> vertices = jobGraph.getVertices();
        vertices.forEach(jobVertex -> assertEquals(jobVertex.getParallelism(), 1));
        JobRescaleAction jobRescaleAction = new JobRescaleAction(10, new HashSet<>());
        jobRescaleAction.updateJobGraph(
                jobGraph,
                ClassLoader.getSystemClassLoader(),
                (sourceJobVertexId, newParallelism, configuration) -> 0);
        vertices.forEach(jobVertex -> assertEquals(jobVertex.getParallelism(), 10));
        assertEquals(
                jobGraph.getSerializedExecutionConfig()
                        .deserializeValue(ClassLoader.getSystemClassLoader())
                        .getParallelism(),
                10);
    }

    @Test
    public void testRescalingJobVertexParallelismBiggerThanMaxParallelism() {
        JobVertex vertex = jobGraph.getVertices().iterator().next();
        vertex.setMaxParallelism(20);
        JobRescaleAction action = new JobRescaleAction(30, new HashSet<>());
        assertThrows(
                String.format(
                        "Fail to rescaling job vertex %s because the requested new parallelism %s is bigger than the max parallelism %s.",
                        vertex.getID(), 30, vertex.getMaxParallelism()),
                FlinkException.class,
                () ->
                        action.updateJobGraph(
                                jobGraph,
                                ClassLoader.getSystemClassLoader(),
                                (sourceJobVertexId, newParallelism, configuration) -> 0));
    }
}
