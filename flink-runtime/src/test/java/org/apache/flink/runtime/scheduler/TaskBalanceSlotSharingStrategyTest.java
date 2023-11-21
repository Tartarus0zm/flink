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
import org.apache.flink.runtime.scheduler.strategy.ResultPartitionState;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;
import org.apache.flink.runtime.scheduler.strategy.TestingSchedulingExecutionVertex;
import org.apache.flink.runtime.scheduler.strategy.TestingSchedulingTopology;
import org.apache.flink.runtime.testtasks.NoOpInvokable;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.testutils.executor.TestExecutorResource;
import org.apache.flink.util.TestLogger;

import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;

/** Tests for {@link TaskBalanceSlotSharingStrategy}. */
public class TaskBalanceSlotSharingStrategyTest extends TestLogger {
    @ClassRule
    public static final TestExecutorResource<ScheduledExecutorService> EXECUTOR_RESOURCE =
            TestingUtils.defaultExecutorResource();

    private TestingSchedulingTopology topology;

    private static final JobVertexID JOB_VERTEX_ID_1 = new JobVertexID(namedJobVertex((byte) 1));
    private static final JobVertexID JOB_VERTEX_ID_2 = new JobVertexID(namedJobVertex((byte) 2));
    private static final JobVertexID JOB_VERTEX_ID_3 = new JobVertexID(namedJobVertex((byte) 3));
    private static final JobVertexID JOB_VERTEX_ID_4 = new JobVertexID(namedJobVertex((byte) 4));
    private static final JobVertexID JOB_VERTEX_ID_5 = new JobVertexID(namedJobVertex((byte) 5));

    private TestingSchedulingExecutionVertex ev11;
    private TestingSchedulingExecutionVertex ev12;

    private TestingSchedulingExecutionVertex ev21;
    private TestingSchedulingExecutionVertex ev22;

    private TestingSchedulingExecutionVertex ev31;
    private TestingSchedulingExecutionVertex ev32;
    private TestingSchedulingExecutionVertex ev33;
    private TestingSchedulingExecutionVertex ev34;
    private TestingSchedulingExecutionVertex ev35;
    private TestingSchedulingExecutionVertex ev36;

    private TestingSchedulingExecutionVertex ev41;
    private TestingSchedulingExecutionVertex ev42;

    private TestingSchedulingExecutionVertex ev51;
    private TestingSchedulingExecutionVertex ev52;
    private TestingSchedulingExecutionVertex ev53;
    private TestingSchedulingExecutionVertex ev54;
    private TestingSchedulingExecutionVertex ev55;

    private List<TestingSchedulingExecutionVertex> source1;

    private List<TestingSchedulingExecutionVertex> source2;

    private List<TestingSchedulingExecutionVertex> sink1;

    private List<TestingSchedulingExecutionVertex> source3;

    private List<TestingSchedulingExecutionVertex> sink2;

    private static byte[] namedJobVertex(byte name) {
        byte[] result = new byte[16];
        result[0] = name;
        return result;
    }

    @Before
    public void setUp() throws Exception {
        topology = new TestingSchedulingTopology();
    }

    public void setUpJobVertex3() {
        ev11 = topology.newExecutionVertex(JOB_VERTEX_ID_1, 0);
        ev12 = topology.newExecutionVertex(JOB_VERTEX_ID_1, 1);
        ev21 = topology.newExecutionVertex(JOB_VERTEX_ID_2, 0);
        ev22 = topology.newExecutionVertex(JOB_VERTEX_ID_2, 1);
        ev31 = topology.newExecutionVertex(JOB_VERTEX_ID_3, 0);
        ev32 = topology.newExecutionVertex(JOB_VERTEX_ID_3, 1);
        ev33 = topology.newExecutionVertex(JOB_VERTEX_ID_3, 2);
        ev34 = topology.newExecutionVertex(JOB_VERTEX_ID_3, 3);
        ev35 = topology.newExecutionVertex(JOB_VERTEX_ID_3, 4);
        ev36 = topology.newExecutionVertex(JOB_VERTEX_ID_3, 5);
        source1 = Arrays.asList(ev11, ev12);
        source2 = Arrays.asList(ev21, ev22);
        sink1 = Arrays.asList(ev31, ev32, ev33, ev34, ev35, ev36);
    }

    public void setUpJobVertex2() {
        ev41 = topology.newExecutionVertex(JOB_VERTEX_ID_4, 0);
        ev42 = topology.newExecutionVertex(JOB_VERTEX_ID_4, 1);
        ev51 = topology.newExecutionVertex(JOB_VERTEX_ID_5, 0);
        ev52 = topology.newExecutionVertex(JOB_VERTEX_ID_5, 1);
        ev53 = topology.newExecutionVertex(JOB_VERTEX_ID_5, 2);
        ev54 = topology.newExecutionVertex(JOB_VERTEX_ID_5, 3);
        ev55 = topology.newExecutionVertex(JOB_VERTEX_ID_5, 4);
        source3 = Arrays.asList(ev41, ev42);
        sink2 = Arrays.asList(ev51, ev52, ev53, ev54, ev55);
    }

    public void printExecutionSlotSharingGroupsForDebug(SlotSharingStrategy strategy) {
        strategy.getExecutionSlotSharingGroups().stream()
                .map(g -> g.toString())
                .sorted()
                .forEach(x -> log.debug(x));
    }

    @Test
    public void testTaskBalanceIsRespectedWithMultiMaxParallelism() {
        TestingSchedulingExecutionVertex e11 = topology.newExecutionVertex(JOB_VERTEX_ID_1, 0);
        TestingSchedulingExecutionVertex e12 = topology.newExecutionVertex(JOB_VERTEX_ID_1, 1);
        TestingSchedulingExecutionVertex e13 = topology.newExecutionVertex(JOB_VERTEX_ID_1, 2);
        TestingSchedulingExecutionVertex e21 = topology.newExecutionVertex(JOB_VERTEX_ID_2, 0);
        TestingSchedulingExecutionVertex e31 = topology.newExecutionVertex(JOB_VERTEX_ID_3, 0);
        TestingSchedulingExecutionVertex e32 = topology.newExecutionVertex(JOB_VERTEX_ID_3, 1);
        TestingSchedulingExecutionVertex e33 = topology.newExecutionVertex(JOB_VERTEX_ID_3, 2);
        source1 = Arrays.asList(e11, e12, e13);
        source2 = Arrays.asList(e21);
        source3 = Arrays.asList(e31, e32, e33);
        topology.connectAllToAll(source1, source2)
                .withResultPartitionState(ResultPartitionState.CREATED)
                .withResultPartitionType(ResultPartitionType.PIPELINED_BOUNDED)
                .finish();
        topology.connectAllToAll(source2, source3)
                .withResultPartitionState(ResultPartitionState.CREATED)
                .withResultPartitionType(ResultPartitionType.PIPELINED_BOUNDED)
                .finish();

        final SlotSharingGroup slotSharingGroup = new SlotSharingGroup();
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_1);
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_2);
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_3);

        final SlotSharingStrategy strategy =
                new TaskBalanceSlotSharingStrategy(
                        topology,
                        new HashSet<>(Arrays.asList(slotSharingGroup)),
                        Collections.emptySet());
        printExecutionSlotSharingGroupsForDebug(strategy);
        assertThat(
                strategy.getExecutionSlotSharingGroup(e11.getId()).getExecutionVertexIds(),
                containsInAnyOrder(e11.getId(), e21.getId(), e33.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(e12.getId()).getExecutionVertexIds(),
                containsInAnyOrder(e12.getId(), e31.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(e13.getId()).getExecutionVertexIds(),
                containsInAnyOrder(e13.getId(), e32.getId()));
    }

    @Test
    public void testCoLocationConstraintIsRespected() {
        setUpJobVertex3();
        topology.connectAllToAll(source1, sink1)
                .withResultPartitionState(ResultPartitionState.CREATED)
                .withResultPartitionType(ResultPartitionType.PIPELINED_BOUNDED)
                .finish();
        topology.connectAllToAll(source2, sink1)
                .withResultPartitionState(ResultPartitionState.CREATED)
                .withResultPartitionType(ResultPartitionType.PIPELINED_BOUNDED)
                .finish();

        final SlotSharingGroup slotSharingGroup = new SlotSharingGroup();
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_1);
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_2);
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_3);

        final CoLocationGroup coLocationGroup =
                new TestingCoLocationGroup(JOB_VERTEX_ID_2, JOB_VERTEX_ID_3);
        final Set<CoLocationGroup> coLocationGroups = Collections.singleton(coLocationGroup);

        final SlotSharingStrategy strategy =
                new TaskBalanceSlotSharingStrategy(
                        topology, new HashSet<>(Arrays.asList(slotSharingGroup)), coLocationGroups);
        printExecutionSlotSharingGroupsForDebug(strategy);
        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(6));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev11.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev11.getId(), ev35.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev12.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev12.getId(), ev36.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev21.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev21.getId(), ev31.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev22.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev22.getId(), ev32.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev33.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev33.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev34.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev34.getId()));
    }

    @Test
    public void testTaskBalanceIsRespectedWithMultiRegionAndCoLocationAndSlotShare() {
        setUpJobVertex3();
        topology.connectAllToAll(source1, sink1)
                .withResultPartitionState(ResultPartitionState.CREATED)
                .withResultPartitionType(ResultPartitionType.PIPELINED_BOUNDED)
                .finish();
        topology.connectAllToAll(source2, sink1)
                .withResultPartitionState(ResultPartitionState.CREATED)
                .withResultPartitionType(ResultPartitionType.PIPELINED_BOUNDED)
                .finish();
        setUpJobVertex2();
        topology.connectAllToAll(source3, sink2)
                .withResultPartitionState(ResultPartitionState.CREATED)
                .withResultPartitionType(ResultPartitionType.PIPELINED_BOUNDED)
                .finish();

        final SlotSharingGroup slotSharingGroup = new SlotSharingGroup();
        final SlotSharingGroup slotSharingGroup2 = new SlotSharingGroup();
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_1);
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_2);
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_3);
        slotSharingGroup2.addVertexToGroup(JOB_VERTEX_ID_4);
        slotSharingGroup2.addVertexToGroup(JOB_VERTEX_ID_5);
        final CoLocationGroup coLocationGroup =
                new TestingCoLocationGroup(JOB_VERTEX_ID_2, JOB_VERTEX_ID_3);
        final Set<CoLocationGroup> coLocationGroups = Collections.singleton(coLocationGroup);

        final SlotSharingStrategy strategy =
                new TaskBalanceSlotSharingStrategy(
                        topology,
                        new HashSet<>(Arrays.asList(slotSharingGroup, slotSharingGroup2)),
                        coLocationGroups);
        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(11));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev11.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev11.getId(), ev35.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev12.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev12.getId(), ev36.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev21.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev21.getId(), ev31.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev22.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev22.getId(), ev32.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev33.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev33.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev34.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev34.getId()));

        assertThat(
                strategy.getExecutionSlotSharingGroup(ev41.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev41.getId(), ev54.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev42.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev42.getId(), ev55.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev51.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev51.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev52.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev52.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev53.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev53.getId()));
    }

    @Test
    public void testTaskBalanceIsRespectedWithRescaleEdge() {
        setUpJobVertex3();
        topology.connect(ev11, ev31);
        topology.connect(ev11, ev32);
        topology.connect(ev11, ev33);
        topology.connect(ev12, ev34);
        topology.connect(ev12, ev35);
        topology.connect(ev12, ev36);

        topology.connect(ev21, ev31);
        topology.connect(ev21, ev32);
        topology.connect(ev21, ev33);
        topology.connect(ev22, ev34);
        topology.connect(ev22, ev35);
        topology.connect(ev22, ev36);
        final SlotSharingGroup slotSharingGroup = new SlotSharingGroup();
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_1);
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_2);
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_3);
        final SlotSharingStrategy strategy =
                new TaskBalanceSlotSharingStrategy(
                        topology, Collections.singleton(slotSharingGroup), Collections.emptySet());
        printExecutionSlotSharingGroupsForDebug(strategy);
        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(6));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev11.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev11.getId(), ev33.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev12.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev12.getId(), ev34.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev21.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev21.getId(), ev36.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev22.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev22.getId(), ev35.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev31.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev31.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev32.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev32.getId()));
    }

    @Test
    public void testTaskBalanceIsRespectedIsRespectedWithAllToAllEdge() {
        setUpJobVertex2();
        topology.connectAllToAll(source3, sink2)
                .withResultPartitionState(ResultPartitionState.CREATED)
                .withResultPartitionType(ResultPartitionType.PIPELINED_BOUNDED)
                .finish();

        final SlotSharingGroup slotSharingGroup = new SlotSharingGroup();
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_4);
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_5);
        final CoLocationGroup coLocationGroup =
                new TestingCoLocationGroup(JOB_VERTEX_ID_2, JOB_VERTEX_ID_3);
        final Set<CoLocationGroup> coLocationGroups = Collections.singleton(coLocationGroup);

        final SlotSharingStrategy strategy =
                new TaskBalanceSlotSharingStrategy(
                        topology, new HashSet<>(Arrays.asList(slotSharingGroup)), coLocationGroups);
        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(5));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev41.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev41.getId(), ev54.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev42.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev42.getId(), ev55.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev51.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev51.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev52.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev52.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev53.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev53.getId()));
    }

    @Test
    public void testDisjointVerticesInOneGroup() {
        setUpJobVertex2();
        topology.connectAllToAll(source3, sink2)
                .withResultPartitionState(ResultPartitionState.CREATED)
                .withResultPartitionType(ResultPartitionType.PIPELINED_BOUNDED)
                .finish();
        final SlotSharingGroup slotSharingGroup = new SlotSharingGroup();
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_4);
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_5);
        final SlotSharingStrategy strategy =
                new TaskBalanceSlotSharingStrategy(
                        topology, Collections.singleton(slotSharingGroup), Collections.emptySet());
        printExecutionSlotSharingGroupsForDebug(strategy);
        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(5));

        assertThat(
                strategy.getExecutionSlotSharingGroup(ev41.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev41.getId(), ev54.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev42.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev42.getId(), ev55.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev51.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev51.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev52.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev52.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev53.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev53.getId()));
    }

    @Test
    public void testVerticesInDifferentSlotSharingGroups() {
        setUpJobVertex2();
        topology.connectAllToAll(source3, sink2)
                .withResultPartitionState(ResultPartitionState.CREATED)
                .withResultPartitionType(ResultPartitionType.PIPELINED_BOUNDED)
                .finish();
        final SlotSharingGroup slotSharingGroup = new SlotSharingGroup();
        final SlotSharingGroup slotSharingGroup2 = new SlotSharingGroup();
        slotSharingGroup.addVertexToGroup(JOB_VERTEX_ID_4);
        slotSharingGroup2.addVertexToGroup(JOB_VERTEX_ID_5);
        final SlotSharingStrategy strategy =
                new TaskBalanceSlotSharingStrategy(
                        topology,
                        new HashSet<>(Arrays.asList(slotSharingGroup, slotSharingGroup2)),
                        Collections.emptySet());
        printExecutionSlotSharingGroupsForDebug(strategy);
        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(7));

        assertThat(
                strategy.getExecutionSlotSharingGroup(ev41.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev41.getId()));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev51.getId()).getExecutionVertexIds(),
                containsInAnyOrder(ev51.getId()));
    }

    @Test
    public void testSetSlotSharingGroupResource() {
        setUpJobVertex2();
        topology.connectAllToAll(source3, sink2)
                .withResultPartitionState(ResultPartitionState.CREATED)
                .withResultPartitionType(ResultPartitionType.PIPELINED_BOUNDED)
                .finish();
        final SlotSharingGroup slotSharingGroup1 = new SlotSharingGroup();
        final ResourceProfile resourceProfile1 = ResourceProfile.fromResources(1, 10);
        slotSharingGroup1.addVertexToGroup(JOB_VERTEX_ID_4);
        slotSharingGroup1.setResourceProfile(resourceProfile1);
        final SlotSharingGroup slotSharingGroup2 = new SlotSharingGroup();
        final ResourceProfile resourceProfile2 = ResourceProfile.fromResources(2, 20);
        slotSharingGroup2.addVertexToGroup(JOB_VERTEX_ID_5);
        slotSharingGroup2.setResourceProfile(resourceProfile2);

        final Set<SlotSharingGroup> slotSharingGroups = new HashSet<>();
        slotSharingGroups.add(slotSharingGroup1);
        slotSharingGroups.add(slotSharingGroup2);

        final SlotSharingStrategy strategy =
                new TaskBalanceSlotSharingStrategy(
                        topology, slotSharingGroups, Collections.emptySet());
        printExecutionSlotSharingGroupsForDebug(strategy);
        assertThat(strategy.getExecutionSlotSharingGroups(), hasSize(7));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev41.getId()).getResourceProfile(),
                equalTo(resourceProfile1));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev42.getId()).getResourceProfile(),
                equalTo(resourceProfile1));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev51.getId()).getResourceProfile(),
                equalTo(resourceProfile2));
        assertThat(
                strategy.getExecutionSlotSharingGroup(ev55.getId()).getResourceProfile(),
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

        SlotSharingGroup slotSharingGroup = new SlotSharingGroup();
        slotSharingGroup.addVertexToGroup(v1.getID());
        slotSharingGroup.addVertexToGroup(v2.getID());

        assertEquals(2, v1.getProducedDataSets().size());
        assertEquals(2, v2.getInputs().size());

        final JobGraph jobGraph = JobGraphTestUtils.batchJobGraph(v1, v2);
        final ExecutionGraph executionGraph =
                TestingDefaultExecutionGraphBuilder.newBuilder()
                        .setJobGraph(jobGraph)
                        .build(EXECUTOR_RESOURCE.getExecutor());
        final SchedulingTopology topology = executionGraph.getSchedulingTopology();

        final SlotSharingStrategy strategy =
                new TaskBalanceSlotSharingStrategy(
                        topology, Collections.singleton(slotSharingGroup), Collections.emptySet());
        printExecutionSlotSharingGroupsForDebug(strategy);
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

        final TaskBalanceSlotSharingStrategy strategy =
                new TaskBalanceSlotSharingStrategy(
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
