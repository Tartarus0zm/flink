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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.executiongraph.TestingDefaultExecutionGraphBuilder;
import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationGroup;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationGroupImpl;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;
import org.apache.flink.runtime.scheduler.strategy.TestingSchedulingExecutionVertex;
import org.apache.flink.runtime.scheduler.strategy.TestingSchedulingTopology;
import org.apache.flink.runtime.testtasks.NoOpInvokable;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.testutils.executor.TestExecutorResource;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.TestLogger;

import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.Collectors;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;

/** Tests for {@link LocalPreferTaskBalanceSlotSharingStrategy}. */
public class LocalPreferTaskBalanceSlotSharingStrategyTest extends TestLogger {
    @ClassRule
    public static final TestExecutorResource<ScheduledExecutorService> EXECUTOR_RESOURCE =
            TestingUtils.defaultExecutorResource();

    private TestingSchedulingTopology topology;

    private static final JobVertexID JOB_VERTEX_ID_1 = new JobVertexID();
    private static final JobVertexID JOB_VERTEX_ID_2 = new JobVertexID();

    private TestingSchedulingExecutionVertex ev11;
    private TestingSchedulingExecutionVertex ev12;
    private TestingSchedulingExecutionVertex ev21;
    private TestingSchedulingExecutionVertex ev22;

    private Set<SlotSharingGroup> slotSharingGroups;

    @Before
    public void setUp() throws Exception {
        topology = new TestingSchedulingTopology();

        ev11 = topology.newExecutionVertex(JOB_VERTEX_ID_1, 0);
        ev12 = topology.newExecutionVertex(JOB_VERTEX_ID_1, 1);

        ev21 = topology.newExecutionVertex(JOB_VERTEX_ID_2, 0);
        ev22 = topology.newExecutionVertex(JOB_VERTEX_ID_2, 1);

        final SlotSharingGroup slotSharingGroup = new SlotSharingGroup();
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_1);
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_2);
        slotSharingGroups = Collections.singleton(slotSharingGroup);
    }

    @Test
    public void testCoLocationConstraintIsRespected() {
        topology.connect(ev11, ev22);
        topology.connect(ev12, ev21);

        final CoLocationGroup coLocationGroup =
                new TestingCoLocationGroup(JOB_VERTEX_ID_1, JOB_VERTEX_ID_2);
        final Set<CoLocationGroup> coLocationGroups = Collections.singleton(coLocationGroup);

        final SlotSharingStrategy strategy =
                new LocalPreferTaskBalanceSlotSharingStrategy(
                        topology, slotSharingGroups, coLocationGroups);

        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(2));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev11.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev11.getId(), ev21.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev12.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev12.getId(), ev22.getId()));
    }

    @Test
    public void testInputLocalityIsRespectedWithRescaleEdge() {
        final TestingSchedulingTopology topology = new TestingSchedulingTopology();

        final TestingSchedulingExecutionVertex ev11 =
                topology.newExecutionVertex(JOB_VERTEX_ID_1, 0);
        final TestingSchedulingExecutionVertex ev12 =
                topology.newExecutionVertex(JOB_VERTEX_ID_1, 1);

        final TestingSchedulingExecutionVertex ev21 =
                topology.newExecutionVertex(JOB_VERTEX_ID_2, 0);
        final TestingSchedulingExecutionVertex ev22 =
                topology.newExecutionVertex(JOB_VERTEX_ID_2, 1);
        final TestingSchedulingExecutionVertex ev23 =
                topology.newExecutionVertex(JOB_VERTEX_ID_2, 2);

        topology.connect(ev11, ev21);
        topology.connect(ev11, ev22);
        topology.connect(ev12, ev23);

        final SlotSharingStrategy strategy =
                new LocalPreferTaskBalanceSlotSharingStrategy(
                        topology, slotSharingGroups, Collections.emptySet());

        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(3));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev21.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev11.getId(), ev21.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev22.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev22.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev23.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev12.getId(), ev23.getId()));
    }

    @Test
    public void testInputLocalityIsRespectedWithRescaleEdge_1SourceNSink() {
        final TestingSchedulingTopology topology = new TestingSchedulingTopology();

        final TestingSchedulingExecutionVertex ev11 =
                topology.newExecutionVertex(JOB_VERTEX_ID_1, 0);
        final TestingSchedulingExecutionVertex ev12 =
                topology.newExecutionVertex(JOB_VERTEX_ID_1, 1);

        final TestingSchedulingExecutionVertex ev21 =
                topology.newExecutionVertex(JOB_VERTEX_ID_2, 0);
        final TestingSchedulingExecutionVertex ev22 =
                topology.newExecutionVertex(JOB_VERTEX_ID_2, 1);
        final TestingSchedulingExecutionVertex ev23 =
                topology.newExecutionVertex(JOB_VERTEX_ID_2, 2);
        final TestingSchedulingExecutionVertex ev24 =
                topology.newExecutionVertex(JOB_VERTEX_ID_2, 3);
        final TestingSchedulingExecutionVertex ev25 =
                topology.newExecutionVertex(JOB_VERTEX_ID_2, 4);
        final TestingSchedulingExecutionVertex ev26 =
                topology.newExecutionVertex(JOB_VERTEX_ID_2, 5);

        topology.connect(ev11, ev21);
        topology.connect(ev11, ev22);
        topology.connect(ev11, ev23);
        topology.connect(ev12, ev24);
        topology.connect(ev12, ev25);
        topology.connect(ev12, ev26);

        final SlotSharingStrategy strategy =
                new LocalPreferTaskBalanceSlotSharingStrategy(
                        topology, slotSharingGroups, Collections.emptySet(), 3);

        Map<ExecutionSlotSharingGroup, LogicalTaskManagerDeployment>
                executionSlotSharingGroupsByTaskManager =
                        strategy.getExecutionSlotSharingGroupsByTaskManager();
        List<LogicalTaskManagerDeployment> logicalTaskManagerDeployments =
                CollectionUtil.iterableToList(
                        new HashSet<>(executionSlotSharingGroupsByTaskManager.values()));

        assertThat(logicalTaskManagerDeployments, hasSize(2));
        executionSlotSharingGroupsByTaskManager
                .values()
                .forEach(
                        deployment ->
                                assertThat(deployment.getExecutionSlotSharingGroups(), hasSize(3)));

        Set<ExecutionVertexID> tm1Vertices =
                logicalTaskManagerDeployments.get(0).getExecutionSlotSharingGroups().stream()
                        .flatMap(group -> group.getExecutionVertexIds().stream())
                        .collect(Collectors.toSet());
        assertThat(tm1Vertices, hasSize(4));

        Set<ExecutionVertexID> tm2Vertices =
                logicalTaskManagerDeployments.get(1).getExecutionSlotSharingGroups().stream()
                        .flatMap(group -> group.getExecutionVertexIds().stream())
                        .collect(Collectors.toSet());
        assertThat(tm2Vertices, hasSize(4));

        if (tm1Vertices.contains(ev11.getId())) {
            assertThat(
                    tm1Vertices,
                    containsInAnyOrder(ev11.getId(), ev21.getId(), ev22.getId(), ev23.getId()));
            assertThat(
                    tm2Vertices,
                    containsInAnyOrder(ev12.getId(), ev24.getId(), ev25.getId(), ev26.getId()));
        } else {
            assertThat(
                    tm2Vertices,
                    containsInAnyOrder(ev11.getId(), ev21.getId(), ev22.getId(), ev23.getId()));
            assertThat(
                    tm1Vertices,
                    containsInAnyOrder(ev12.getId(), ev24.getId(), ev25.getId(), ev26.getId()));
        }
    }

    @Test
    public void testInputLocalityIsRespectedWithRescaleEdge_NSource1Sink() {
        final TestingSchedulingTopology topology = new TestingSchedulingTopology();

        final TestingSchedulingExecutionVertex ev11 =
                topology.newExecutionVertex(JOB_VERTEX_ID_1, 0);
        final TestingSchedulingExecutionVertex ev12 =
                topology.newExecutionVertex(JOB_VERTEX_ID_1, 1);
        final TestingSchedulingExecutionVertex ev13 =
                topology.newExecutionVertex(JOB_VERTEX_ID_1, 2);
        final TestingSchedulingExecutionVertex ev14 =
                topology.newExecutionVertex(JOB_VERTEX_ID_1, 3);
        final TestingSchedulingExecutionVertex ev15 =
                topology.newExecutionVertex(JOB_VERTEX_ID_1, 4);
        final TestingSchedulingExecutionVertex ev16 =
                topology.newExecutionVertex(JOB_VERTEX_ID_1, 5);

        final TestingSchedulingExecutionVertex ev21 =
                topology.newExecutionVertex(JOB_VERTEX_ID_2, 0);
        final TestingSchedulingExecutionVertex ev22 =
                topology.newExecutionVertex(JOB_VERTEX_ID_2, 1);

        topology.connect(ev11, ev21);
        topology.connect(ev12, ev21);
        topology.connect(ev13, ev21);
        topology.connect(ev14, ev22);
        topology.connect(ev15, ev22);
        topology.connect(ev16, ev22);

        final SlotSharingStrategy strategy =
                new LocalPreferTaskBalanceSlotSharingStrategy(
                        topology, slotSharingGroups, Collections.emptySet(), 3);

        Map<ExecutionSlotSharingGroup, LogicalTaskManagerDeployment>
                executionSlotSharingGroupsByTaskManager =
                        strategy.getExecutionSlotSharingGroupsByTaskManager();
        List<LogicalTaskManagerDeployment> logicalTaskManagerDeployments =
                CollectionUtil.iterableToList(
                        new HashSet<>(executionSlotSharingGroupsByTaskManager.values()));

        assertThat(logicalTaskManagerDeployments, hasSize(2));
        assertThat(
                logicalTaskManagerDeployments.get(0).getExecutionSlotSharingGroups(), hasSize(3));
        assertThat(
                logicalTaskManagerDeployments.get(1).getExecutionSlotSharingGroups(), hasSize(3));

        Set<ExecutionVertexID> tm1Vertices =
                logicalTaskManagerDeployments.get(0).getExecutionSlotSharingGroups().stream()
                        .flatMap(group -> group.getExecutionVertexIds().stream())
                        .collect(Collectors.toSet());
        assertThat(tm1Vertices, hasSize(4));

        Set<ExecutionVertexID> tm2Vertices =
                logicalTaskManagerDeployments.get(1).getExecutionSlotSharingGroups().stream()
                        .flatMap(group -> group.getExecutionVertexIds().stream())
                        .collect(Collectors.toSet());
        assertThat(tm2Vertices, hasSize(4));

        if (tm1Vertices.contains(ev11.getId())) {
            assertThat(
                    tm1Vertices,
                    containsInAnyOrder(ev11.getId(), ev12.getId(), ev13.getId(), ev21.getId()));
            assertThat(
                    tm2Vertices,
                    containsInAnyOrder(ev14.getId(), ev15.getId(), ev16.getId(), ev22.getId()));
        } else {
            assertThat(
                    tm2Vertices,
                    containsInAnyOrder(ev11.getId(), ev12.getId(), ev13.getId(), ev21.getId()));
            assertThat(
                    tm1Vertices,
                    containsInAnyOrder(ev14.getId(), ev15.getId(), ev16.getId(), ev22.getId()));
        }
    }

    @Test
    public void testInputLocalityIsRespectedWithAllToAllEdge() {
        final TestingSchedulingTopology topology = new TestingSchedulingTopology();

        final List<TestingSchedulingExecutionVertex> producer =
                topology.addExecutionVertices()
                        .withParallelism(6)
                        .withJobVertexID(JOB_VERTEX_ID_1)
                        .finish();
        final List<TestingSchedulingExecutionVertex> consumer =
                topology.addExecutionVertices()
                        .withParallelism(6)
                        .withJobVertexID(JOB_VERTEX_ID_2)
                        .finish();

        topology.connectAllToAll(producer, consumer)
                .withResultPartitionType(ResultPartitionType.BLOCKING)
                .finish();

        ev11 = producer.get(0);
        ev12 = producer.get(1);

        ev21 = consumer.get(0);
        ev22 = consumer.get(1);

        final SlotSharingStrategy strategy =
                new LocalPreferTaskBalanceSlotSharingStrategy(
                        topology, slotSharingGroups, Collections.emptySet(), 2);

        Map<ExecutionSlotSharingGroup, LogicalTaskManagerDeployment>
                executionSlotSharingGroupsByTaskManager =
                        strategy.getExecutionSlotSharingGroupsByTaskManager();
        List<LogicalTaskManagerDeployment> logicalTaskManagerDeployments =
                CollectionUtil.iterableToList(
                        new HashSet<>(executionSlotSharingGroupsByTaskManager.values()));

        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(6));
        assertThat(logicalTaskManagerDeployments, hasSize(3));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev21.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev11.getId(), ev21.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev22.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev12.getId(), ev22.getId()));
    }

    @Test
    public void testDisjointVerticesInOneGroup() {
        final SlotSharingStrategy strategy =
                new LocalPreferTaskBalanceSlotSharingStrategy(
                        topology, slotSharingGroups, Collections.emptySet());

        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(2));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev11.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev11.getId(), ev21.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev12.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev12.getId(), ev22.getId()));
    }

    @Test
    public void testVerticesInDifferentSlotSharingGroups() {
        final SlotSharingGroup slotSharingGroup1 = new SlotSharingGroup();
        slotSharingGroup1.addVertexToGroup(JOB_VERTEX_ID_1);
        final SlotSharingGroup slotSharingGroup2 = new SlotSharingGroup();
        slotSharingGroup2.addVertexToGroup(JOB_VERTEX_ID_2);

        final Set<SlotSharingGroup> slotSharingGroups = new HashSet<>();
        slotSharingGroups.add(slotSharingGroup1);
        slotSharingGroups.add(slotSharingGroup2);

        final SlotSharingStrategy strategy =
                new LocalPreferTaskBalanceSlotSharingStrategy(
                        topology, slotSharingGroups, Collections.emptySet());

        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(4));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev11.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev11.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev12.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev12.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev21.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev21.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev22.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev22.getId()));
    }

    @Test
    public void testSetSlotSharingGroupResource() {
        final SlotSharingGroup slotSharingGroup1 = new SlotSharingGroup();
        final ResourceProfile resourceProfile1 = ResourceProfile.fromResources(1, 10);
        slotSharingGroup1.addVertexToGroup(JOB_VERTEX_ID_1);
        slotSharingGroup1.setResourceProfile(resourceProfile1);
        final SlotSharingGroup slotSharingGroup2 = new SlotSharingGroup();
        final ResourceProfile resourceProfile2 = ResourceProfile.fromResources(2, 20);
        slotSharingGroup2.addVertexToGroup(JOB_VERTEX_ID_2);
        slotSharingGroup2.setResourceProfile(resourceProfile2);

        final Set<SlotSharingGroup> slotSharingGroups = new HashSet<>();
        slotSharingGroups.add(slotSharingGroup1);
        slotSharingGroups.add(slotSharingGroup2);

        final SlotSharingStrategy strategy =
                new LocalPreferTaskBalanceSlotSharingStrategy(
                        topology, slotSharingGroups, Collections.emptySet());

        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(4));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev11.getId()).getResourceProfile(),
                equalTo(resourceProfile1));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev12.getId()).getResourceProfile(),
                equalTo(resourceProfile1));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev21.getId()).getResourceProfile(),
                equalTo(resourceProfile2));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev22.getId()).getResourceProfile(),
                equalTo(resourceProfile2));
    }

    /**
     * In this test case, there are two JobEdges between two JobVertices. There will be no
     * ExecutionSlotSharingGroup that contains two vertices with the same JobVertexID.
     */
    @Test
    public void testInputLocalityIsRespectedWithTwoEdgesBetweenTwoVertices() throws Exception {
        int parallelism = 4;

        JobVertex v1 = createJobVertex("v1", JOB_VERTEX_ID_1, parallelism);
        JobVertex v2 = createJobVertex("v2", JOB_VERTEX_ID_2, parallelism);

        v2.connectNewDataSetAsInput(
                v1, DistributionPattern.ALL_TO_ALL, ResultPartitionType.BLOCKING);
        v2.connectNewDataSetAsInput(
                v1, DistributionPattern.ALL_TO_ALL, ResultPartitionType.BLOCKING);

        assertEquals(2, v1.getProducedDataSets().size());
        assertEquals(2, v2.getInputs().size());

        final JobGraph jobGraph = JobGraphTestUtils.batchJobGraph(v1, v2);
        final ExecutionGraph executionGraph =
                TestingDefaultExecutionGraphBuilder.newBuilder()
                        .setJobGraph(jobGraph)
                        .build(EXECUTOR_RESOURCE.getExecutor());
        final SchedulingTopology topology = executionGraph.getSchedulingTopology();

        final SlotSharingStrategy strategy =
                new LocalPreferTaskBalanceSlotSharingStrategy(
                        topology, slotSharingGroups, Collections.emptySet());

        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(4));

        ExecutionVertex[] ev1 =
                Objects.requireNonNull(executionGraph.getJobVertex(JOB_VERTEX_ID_1))
                        .getTaskVertices();
        ExecutionVertex[] ev2 =
                Objects.requireNonNull(executionGraph.getJobVertex(JOB_VERTEX_ID_2))
                        .getTaskVertices();
        for (int i = 0; i < parallelism; i++) {
            assertThat(
                    strategy.getExecutionSlotSharingGroup(ev1[i].getID()).getExecutionVertexIds(),
                    containsInAnyOrder(ev1[i].getID(), ev2[i].getID()));
        }
    }

    @Test
    public void testGetExecutionSlotSharingGroupOfLateAttachedVertices() {

        JobVertexID jobVertexID1 = new JobVertexID();
        JobVertexID jobVertexID2 = new JobVertexID();
        JobVertexID jobVertexID3 = new JobVertexID();

        final SlotSharingGroup slotSharingGroup1 = new SlotSharingGroup();
        slotSharingGroup1.addVertexToGroup(jobVertexID1);
        slotSharingGroup1.addVertexToGroup(jobVertexID2);

        final SlotSharingGroup slotSharingGroup2 = new SlotSharingGroup();
        slotSharingGroup2.addVertexToGroup(jobVertexID3);

        TestingSchedulingTopology topology = new TestingSchedulingTopology();

        TestingSchedulingExecutionVertex ev1 = topology.newExecutionVertex(jobVertexID1, 0);
        TestingSchedulingExecutionVertex ev2 = topology.newExecutionVertex(jobVertexID2, 0);
        topology.connect(ev1, ev2);

        final LocalPreferTaskBalanceSlotSharingStrategy strategy =
                new LocalPreferTaskBalanceSlotSharingStrategy(
                        topology,
                        new HashSet<>(Arrays.asList(slotSharingGroup1, slotSharingGroup2)),
                        Collections.emptySet());

        assertThat(strategy.getExecutionSlotSharingGroups().size(), is(1));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev1.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev1.getId(), ev2.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev2.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev1.getId(), ev2.getId()));

        // add new job vertices and notify scheduling topology updated
        TestingSchedulingExecutionVertex ev3 = topology.newExecutionVertex(jobVertexID3, 0);
        topology.connect(ev2, ev3, ResultPartitionType.BLOCKING);
        strategy.notifySchedulingTopologyUpdated(topology, Collections.singletonList(ev3.getId()));

        assertThat(strategy.getExecutionSlotSharingGroups().size(), is(2));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev1.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev1.getId(), ev2.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev2.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev1.getId(), ev2.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev3.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev3.getId()));
    }

    private static JobVertex createJobVertex(
            String vertexName, JobVertexID vertexId, int parallelism) {
        JobVertex jobVertex = new JobVertex(vertexName, vertexId);
        jobVertex.setParallelism(parallelism);
        jobVertex.setInvokableClass(NoOpInvokable.class);
        return jobVertex;
    }

    private static class TestingCoLocationGroup extends CoLocationGroupImpl {

        private final List<JobVertexID> vertexIDs;

        private TestingCoLocationGroup(JobVertexID... vertexIDs) {
            this.vertexIDs = Arrays.asList(vertexIDs);
        }

        @Override
        public List<JobVertexID> getVertexIds() {
            return vertexIDs;
        }
    }
}
