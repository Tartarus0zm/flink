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

import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.update.action.JobVertexRescaleAction;
import org.apache.flink.util.FlinkException;

import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/** Tests for {@link JobVertexRescaleAction}. */
public class JobVertexRescaleActionTest {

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
        this.jobGraph = JobGraphTestUtils.streamingJobGraph(vertex1, vertex2, vertex3);
    }

    @Test
    public void testRescalingJobVertex() throws Exception {
        Iterable<JobVertex> vertices = jobGraph.getVertices();
        vertices.forEach(jobVertex -> assertEquals(jobVertex.getParallelism(), 1));
        List<JobVertexRescaleAction> actionList = new ArrayList<>();
        vertices.forEach(
                jobVertex ->
                        actionList.add(
                                new JobVertexRescaleAction(
                                        jobVertex.getID(),
                                        Math.abs((jobVertex.getID().hashCode() % 10)) + 1)));
        for (JobVertexRescaleAction action : actionList) {
            action.updateJobGraph(
                    jobGraph,
                    ClassLoader.getSystemClassLoader(),
                    (sourceJobVertexId, newParallelism, configuration) -> 0);
        }
        vertices.forEach(
                jobVertex ->
                        assertEquals(
                                jobVertex.getParallelism(),
                                Math.abs((jobVertex.getID().hashCode() % 10)) + 1));
    }

    @Test
    public void testRescalingJobVertexParallelismBiggerThanMaxParallelism() {
        JobVertex vertex = jobGraph.getVertices().iterator().next();
        vertex.setMaxParallelism(20);
        JobVertexRescaleAction action = new JobVertexRescaleAction(vertex.getID(), 30);
        assertThrows(
                String.format(
                        "Fail to rescaling job vertex %s because the requested new parallelism %s is bigger than the max parallelism %s.",
                        vertex.getID(), 30, vertex.getMaxParallelism()),
                FlinkException.class,
                () -> action.updateVertex(vertex));
    }
}
