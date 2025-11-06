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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.runtime.instance.SlotSharingGroupId;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationConstraint;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationGroup;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingExecutionVertex;
import org.apache.flink.runtime.scheduler.strategy.SchedulingResultPartition;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * This strategy tries to balance the number of tasks in the same SlotSharingGroup and reduce remote
 * data exchanges. Execution vertices, which are connected and belong to the same SlotSharingGroup,
 * tend to be put in the same ExecutionSlotSharingGroup. Co-location constraints will be respected.
 */
public class TaskBalanceSlotSharingStrategy
        implements SlotSharingStrategy, SchedulingTopologyListener {

    private static final Logger LOG = LoggerFactory.getLogger(TaskBalanceSlotSharingStrategy.class);
    private final Map<ExecutionVertexID, ExecutionSlotSharingGroup> executionSlotSharingGroupMap;
    private final Set<SlotSharingGroup> logicalSlotSharingGroups;
    private final Set<CoLocationGroup> coLocationGroups;
    private final Map<ExecutionSlotSharingGroup, LogicalTaskManagerDeployment>
            essgLogicalTaskManagerDeploymentMap;
    private final int numSlotsPerTaskManager;

    @VisibleForTesting
    TaskBalanceSlotSharingStrategy(
            final SchedulingTopology topology,
            final Set<SlotSharingGroup> logicalSlotSharingGroups,
            final Set<CoLocationGroup> coLocationGroups) {
        this(topology, logicalSlotSharingGroups, coLocationGroups, 1);
    }

    TaskBalanceSlotSharingStrategy(
            final SchedulingTopology topology,
            final Set<SlotSharingGroup> logicalSlotSharingGroups,
            final Set<CoLocationGroup> coLocationGroups,
            final int numSlotsPerTaskManager) {
        this.logicalSlotSharingGroups = checkNotNull(logicalSlotSharingGroups);
        this.coLocationGroups = checkNotNull(coLocationGroups);
        this.executionSlotSharingGroupMap =
                new ExecutionSlotSharingGroupBuilder(
                                topology,
                                logicalSlotSharingGroups,
                                coLocationGroups,
                                numSlotsPerTaskManager)
                        .build();
        this.numSlotsPerTaskManager = numSlotsPerTaskManager;
        this.essgLogicalTaskManagerDeploymentMap = new HashMap<>();
    }

    @Override
    public ExecutionSlotSharingGroup getExecutionSlotSharingGroup(
            final ExecutionVertexID executionVertexId) {
        return executionSlotSharingGroupMap.get(executionVertexId);
    }

    @Override
    public Set<ExecutionSlotSharingGroup> getExecutionSlotSharingGroups() {
        return new HashSet<>(executionSlotSharingGroupMap.values());
    }

    @Override
    public Map<ExecutionSlotSharingGroup, LogicalTaskManagerDeployment>
            getExecutionSlotSharingGroupsByTaskManager() {
        return Collections.unmodifiableMap(essgLogicalTaskManagerDeploymentMap);
    }

    @Override
    public void notifySchedulingTopologyUpdated(
            SchedulingTopology schedulingTopology, List<ExecutionVertexID> newExecutionVertices) {
        final Map<ExecutionVertexID, ExecutionSlotSharingGroup> newMap =
                new TaskBalanceSlotSharingStrategy.ExecutionSlotSharingGroupBuilder(
                                schedulingTopology,
                                logicalSlotSharingGroups,
                                coLocationGroups,
                                numSlotsPerTaskManager)
                        .build();

        for (ExecutionVertexID vertexId : newMap.keySet()) {
            final ExecutionSlotSharingGroup newEssg = newMap.get(vertexId);
            final ExecutionSlotSharingGroup oldEssg = executionSlotSharingGroupMap.get(vertexId);
            if (oldEssg == null) {
                executionSlotSharingGroupMap.put(vertexId, newEssg);
            } else {
                // ensures that existing slot sharing groups are not changed
                checkState(
                        oldEssg.getExecutionVertexIds().equals(newEssg.getExecutionVertexIds()),
                        "Existing ExecutionSlotSharingGroups are changed after topology update");
            }
        }
    }

    static class Factory implements SlotSharingStrategy.Factory {

        public TaskBalanceSlotSharingStrategy create(
                final SchedulingTopology topology,
                final Set<SlotSharingGroup> logicalSlotSharingGroups,
                final Set<CoLocationGroup> coLocationGroups,
                final int numSlotsPerTaskManager) {

            return new TaskBalanceSlotSharingStrategy(
                    topology, logicalSlotSharingGroups, coLocationGroups, numSlotsPerTaskManager);
        }
    }

    private static class ExecutionSlotSharingGroupBuilder {
        private final SchedulingTopology topology;

        private final Map<JobVertexID, SlotSharingGroupId> slotSharingGroupMap;
        private final Map<SlotSharingGroupId, SlotSharingGroup> slotSharingGroupIdMapMap;

        private final Map<JobVertexID, CoLocationGroup> coLocationGroupMap;

        private final Map<ExecutionVertexID, ExecutionSlotSharingGroup>
                executionSlotSharingGroupMap;

        final Map<CoLocationConstraint, ExecutionSlotSharingGroup>
                constraintToExecutionSlotSharingGroupMap;

        final Map<SlotSharingGroupId, Deque<ExecutionSlotSharingGroup>> executionSlotSharingGroups;

        private final Map<ExecutionSlotSharingGroup, Set<JobVertexID>> assignedJobVerticesForGroups;

        private final Map<SlotSharingGroupId, Integer> numExecutionSlotSharingGroups;
        private final int numSlotsPerTaskManager;

        private ExecutionSlotSharingGroupBuilder(
                final SchedulingTopology topology,
                final Set<SlotSharingGroup> logicalSlotSharingGroups,
                final Set<CoLocationGroup> coLocationGroups,
                final int numSlotsPerTaskManager) {

            this.numSlotsPerTaskManager = numSlotsPerTaskManager;
            this.topology = checkNotNull(topology);

            this.slotSharingGroupMap = new HashMap<>();
            this.slotSharingGroupIdMapMap = new HashMap<>();

            for (SlotSharingGroup slotSharingGroup : logicalSlotSharingGroups) {
                slotSharingGroupIdMapMap.put(
                        slotSharingGroup.getSlotSharingGroupId(), slotSharingGroup);
                for (JobVertexID jobVertexId : slotSharingGroup.getJobVertexIds()) {
                    slotSharingGroupMap.put(jobVertexId, slotSharingGroup.getSlotSharingGroupId());
                }
            }

            this.coLocationGroupMap = new HashMap<>();
            for (CoLocationGroup coLocationGroup : coLocationGroups) {
                for (JobVertexID jobVertexId : coLocationGroup.getVertexIds()) {
                    coLocationGroupMap.put(jobVertexId, coLocationGroup);
                }
            }

            executionSlotSharingGroupMap = new HashMap<>();
            constraintToExecutionSlotSharingGroupMap = new HashMap<>();
            executionSlotSharingGroups = new HashMap<>();
            assignedJobVerticesForGroups = new IdentityHashMap<>();
            numExecutionSlotSharingGroups = new HashMap<>();
        }

        /**
         * Build ExecutionSlotSharingGroups for all vertices in the topology. The
         * ExecutionSlotSharingGroup of a vertex is determined in order below:
         *
         * <p>1. try finding an existing group of the corresponding co-location constraint.
         *
         * <p>2. create all new groups.
         *
         * <p>3. try finding an available group of its producer vertex if the producer is in the
         * same slot sharing group.
         *
         * <p>4. try finding any available group.
         *
         * <p>TODO: When the jobVertex parallelism is equal to the maximum parallelism of the
         * slotShareGroup, it should be directly allocated in the order of sub-index
         */
        private Map<ExecutionVertexID, ExecutionSlotSharingGroup> build() {
            final LinkedHashMap<JobVertexID, List<SchedulingExecutionVertex>> allVertices =
                    getExecutionVertices();
            LOG.debug("SlotSharingGroups max parallelism :{}.", numExecutionSlotSharingGroups);

            // loop on job vertices so that an execution vertex will not be added into a group
            // if that group better fits another execution vertex
            for (Entry<JobVertexID, List<SchedulingExecutionVertex>> entry :
                    allVertices.entrySet()) {
                String jovbVertexId = entry.getKey().toString();
                List<SchedulingExecutionVertex> executionVertices = entry.getValue();
                LOG.debug(
                        "find ExecutionSlotSharingGroup for jobVertex {} with parallelism {}.",
                        jovbVertexId,
                        executionVertices.size());
                List<SchedulingExecutionVertex> remaining =
                        tryFindOptimalAvailableExecutionSlotSharingGroupFor(executionVertices);
                createNewExecutionSlotSharingGroup(remaining);
                findAvailableExecutionSlotSharingGroupFor(remaining);

                updateConstraintToExecutionSlotSharingGroupMap(executionVertices);
            }

            return executionSlotSharingGroupMap;
        }

        private LinkedHashMap<JobVertexID, List<SchedulingExecutionVertex>> getExecutionVertices() {
            final LinkedHashMap<JobVertexID, List<SchedulingExecutionVertex>> vertices =
                    new LinkedHashMap<>();
            for (SchedulingExecutionVertex executionVertex : topology.getVertices()) {
                final List<SchedulingExecutionVertex> executionVertexGroup =
                        vertices.computeIfAbsent(
                                executionVertex.getId().getJobVertexId(), k -> new ArrayList<>());
                executionVertexGroup.add(executionVertex);
            }

            for (List<SchedulingExecutionVertex> executionVertexGroup : vertices.values()) {
                final SlotSharingGroupId slotSharingGroupId =
                        getSlotSharingGroupId(executionVertexGroup.get(0).getId());
                int max =
                        numExecutionSlotSharingGroups.computeIfAbsent(
                                slotSharingGroupId, k -> Integer.MIN_VALUE);
                max = Math.max(max, executionVertexGroup.size());
                numExecutionSlotSharingGroups.put(slotSharingGroupId, max);
            }

            return vertices;
        }

        private ExecutionSlotSharingGroup tryFindAvailableCoLocatedExecutionSlotSharingGroupFor(
                final SchedulingExecutionVertex executionVertex) {
            final ExecutionVertexID executionVertexId = executionVertex.getId();
            final CoLocationGroup coLocationGroup =
                    coLocationGroupMap.get(executionVertexId.getJobVertexId());
            if (coLocationGroup != null) {
                final CoLocationConstraint constraint =
                        coLocationGroup.getLocationConstraint(executionVertexId.getSubtaskIndex());
                return constraintToExecutionSlotSharingGroupMap.get(constraint);
            } else {
                return null;
            }
        }

        private ExecutionSlotSharingGroup tryFindAvailableProducerExecutionSlotSharingGroupFor(
                final SchedulingExecutionVertex executionVertex) {

            final ExecutionVertexID executionVertexId = executionVertex.getId();

            for (SchedulingResultPartition partition : executionVertex.getConsumedResults()) {
                final ExecutionVertexID producerVertexId = partition.getProducer().getId();
                if (!inSameLogicalSlotSharingGroup(producerVertexId, executionVertexId)) {
                    continue;
                }

                final ExecutionSlotSharingGroup producerGroup =
                        executionSlotSharingGroupMap.get(producerVertexId);

                checkState(producerGroup != null);
                if (isGroupAvailableForVertex(producerGroup, executionVertexId)
                        && isMinNumTasksGroup(producerGroup, producerVertexId)) {
                    return producerGroup;
                }
            }

            return null;
        }

        private boolean inSameLogicalSlotSharingGroup(
                final ExecutionVertexID executionVertexId1,
                final ExecutionVertexID executionVertexId2) {

            return Objects.equals(
                    getSlotSharingGroupId(executionVertexId1),
                    getSlotSharingGroupId(executionVertexId2));
        }

        private SlotSharingGroupId getSlotSharingGroupId(
                final ExecutionVertexID executionVertexId) {
            // slot sharing group of a vertex would never be null in production
            return checkNotNull(slotSharingGroupMap.get(executionVertexId.getJobVertexId()));
        }

        private boolean isGroupAvailableForVertex(
                final ExecutionSlotSharingGroup executionSlotSharingGroup,
                final ExecutionVertexID executionVertexId) {

            final Set<JobVertexID> assignedVertices =
                    assignedJobVerticesForGroups.get(executionSlotSharingGroup);
            return assignedVertices == null
                    || !assignedVertices.contains(executionVertexId.getJobVertexId());
        }

        private boolean isMinNumTasksGroup(
                final ExecutionSlotSharingGroup executionSlotSharingGroup,
                final ExecutionVertexID executionVertexId) {
            final SlotSharingGroupId slotSharingGroupId = getSlotSharingGroupId(executionVertexId);
            final Deque<ExecutionSlotSharingGroup> groups =
                    executionSlotSharingGroups.get(slotSharingGroupId);

            boolean isMinNumTasksGroup = false;
            if (groups != null && groups.peekFirst() != null) {
                int min = groups.peekFirst().getExecutionVertexIds().size();
                isMinNumTasksGroup =
                        executionSlotSharingGroup.getExecutionVertexIds().size() <= min;

                if (isMinNumTasksGroup) {
                    groups.remove(executionSlotSharingGroup);
                    groups.addLast(executionSlotSharingGroup);
                }
            }

            return isMinNumTasksGroup;
        }

        private void findAvailableExecutionSlotSharingGroupFor(
                final List<SchedulingExecutionVertex> executionVertices) {

            for (SchedulingExecutionVertex executionVertex : executionVertices) {

                final SlotSharingGroupId slotSharingGroupId =
                        getSlotSharingGroupId(executionVertex.getId());
                final Deque<ExecutionSlotSharingGroup> groups =
                        executionSlotSharingGroups.get(slotSharingGroupId);
                ExecutionSlotSharingGroup group =
                        tryFindAvailableProducerExecutionSlotSharingGroupFor(executionVertex);

                if (group != null) {
                    LOG.debug("find group for ev {} from producer.", executionVertex.getId());
                    addVertexToExecutionSlotSharingGroup(executionVertex, group);
                    continue;
                }
                int size = groups.size();
                for (int i = 0; i < size; i++) {
                    ExecutionSlotSharingGroup executionSlotSharingGroup = groups.pollFirst();
                    if (executionSlotSharingGroup != null
                            && isGroupAvailableForVertex(
                                    executionSlotSharingGroup, executionVertex.getId())) {
                        groups.offerLast(executionSlotSharingGroup);
                        LOG.debug(
                                "find group for ev {} from same SlotSharingGroup.",
                                executionVertex.getId());
                        addVertexToExecutionSlotSharingGroup(
                                executionVertex, executionSlotSharingGroup);
                        break;
                    } else {
                        groups.offerLast(executionSlotSharingGroup);
                    }
                }
            }
        }

        private void addVertexToExecutionSlotSharingGroup(
                final SchedulingExecutionVertex vertex, final ExecutionSlotSharingGroup group) {
            LOG.debug("add vertex {} to group {}.", vertex.getId(), group.hashCode());
            group.addVertex(vertex.getId());
            executionSlotSharingGroupMap.put(vertex.getId(), group);
            assignedJobVerticesForGroups
                    .computeIfAbsent(group, k -> new HashSet<>())
                    .add(vertex.getId().getJobVertexId());
        }

        private void createNewExecutionSlotSharingGroup(
                final List<SchedulingExecutionVertex> executionVertices) {
            Iterator<SchedulingExecutionVertex> remaining = executionVertices.iterator();
            while (remaining.hasNext()) {
                SchedulingExecutionVertex executionVertex = remaining.next();
                final SlotSharingGroupId slotSharingGroupId =
                        getSlotSharingGroupId(executionVertex.getId());
                int maxGroups = numExecutionSlotSharingGroups.get(slotSharingGroupId);
                final Deque<ExecutionSlotSharingGroup> groups =
                        executionSlotSharingGroups.computeIfAbsent(
                                slotSharingGroupId, k -> new ArrayDeque<>());
                int currentGroups = groups.size();

                if (currentGroups < maxGroups) {
                    ExecutionSlotSharingGroup group = new ExecutionSlotSharingGroup();
                    group.setResourceProfile(
                            slotSharingGroupIdMapMap.get(slotSharingGroupId).getResourceProfile());
                    groups.offerLast(group);
                    LOG.debug("create new group for ev {}.", executionVertex.getId());
                    addVertexToExecutionSlotSharingGroup(executionVertex, group);
                    remaining.remove();
                } else {
                    break;
                }
            }
        }

        private List<SchedulingExecutionVertex> tryFindOptimalAvailableExecutionSlotSharingGroupFor(
                final List<SchedulingExecutionVertex> executionVertices) {

            final List<SchedulingExecutionVertex> remaining = new ArrayList<>();
            for (SchedulingExecutionVertex executionVertex : executionVertices) {
                ExecutionSlotSharingGroup group =
                        tryFindAvailableCoLocatedExecutionSlotSharingGroupFor(executionVertex);

                if (group == null) {
                    remaining.add(executionVertex);
                } else {
                    LOG.debug("find group for ev {} by coLocationGroup.", executionVertex.getId());
                    addVertexToExecutionSlotSharingGroup(executionVertex, group);
                }
            }

            return remaining;
        }

        private void updateConstraintToExecutionSlotSharingGroupMap(
                final List<SchedulingExecutionVertex> executionVertices) {

            for (SchedulingExecutionVertex executionVertex : executionVertices) {
                final ExecutionVertexID executionVertexId = executionVertex.getId();
                final CoLocationGroup coLocationGroup =
                        coLocationGroupMap.get(executionVertexId.getJobVertexId());
                if (coLocationGroup != null) {
                    final CoLocationConstraint constraint =
                            coLocationGroup.getLocationConstraint(
                                    executionVertexId.getSubtaskIndex());

                    constraintToExecutionSlotSharingGroupMap.put(
                            constraint, executionSlotSharingGroupMap.get(executionVertexId));
                }
            }
        }
    }
}
