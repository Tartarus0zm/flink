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
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.instance.SlotSharingGroupId;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationConstraint;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationGroup;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingExecutionVertex;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;
import org.apache.flink.runtime.topology.Vertex;
import org.apache.flink.util.IterableUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * Optimizes scheduling by minimizing remote data exchanges while maintaining task balance.
 * Connected execution vertices within the same SlotSharingGroup are grouped into
 * ExecutionSlotSharingGroups. Co-location constraints are strictly enforced.
 */
public class LocalPreferTaskBalanceSlotSharingStrategy
        implements SlotSharingStrategy, SchedulingTopologyListener {

    private static final Logger LOG =
            LoggerFactory.getLogger(LocalPreferTaskBalanceSlotSharingStrategy.class);
    private final Map<ExecutionVertexID, ExecutionSlotSharingGroup> executionSlotSharingGroupMap;
    private final Set<SlotSharingGroup> logicalSlotSharingGroups;
    private final Set<CoLocationGroup> coLocationGroups;
    private Map<ExecutionSlotSharingGroup, LogicalTaskManagerDeployment> essgGroupByTM =
            new HashMap<>();
    private final int numSlotsPerTaskManager;

    @VisibleForTesting
    LocalPreferTaskBalanceSlotSharingStrategy(
            final SchedulingTopology topology,
            final Set<SlotSharingGroup> logicalSlotSharingGroups,
            final Set<CoLocationGroup> coLocationGroups) {
        this(topology, logicalSlotSharingGroups, coLocationGroups, 1);
    }

    LocalPreferTaskBalanceSlotSharingStrategy(
            final SchedulingTopology topology,
            final Set<SlotSharingGroup> logicalSlotSharingGroups,
            final Set<CoLocationGroup> coLocationGroups,
            final int numSlotsPerTaskManager) {
        this.logicalSlotSharingGroups = checkNotNull(logicalSlotSharingGroups);
        this.coLocationGroups = checkNotNull(coLocationGroups);
        this.executionSlotSharingGroupMap =
                new ExecutionSlotSharingGroupBuilder(
                                topology, logicalSlotSharingGroups, coLocationGroups)
                        .build();
        this.numSlotsPerTaskManager = numSlotsPerTaskManager;
        this.essgGroupByTM = initEssgGroupByTM(executionSlotSharingGroupMap.values());
        AtomicInteger index = new AtomicInteger();
        LOG.debug(
                "Pipeline regions {}",
                IterableUtils.toStream(topology.getAllPipelinedRegions())
                        .map(
                                schedulingPipelinedRegion ->
                                        Tuple2.of(
                                                "Pipelined Region " + index.getAndIncrement(),
                                                IterableUtils.toStream(
                                                                schedulingPipelinedRegion
                                                                        .getVertices())
                                                        .map(Vertex::getId)
                                                        .collect(Collectors.toList())))
                        .collect(Collectors.toList()));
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
        return Collections.unmodifiableMap(essgGroupByTM);
    }

    @Override
    public void notifySchedulingTopologyUpdated(
            SchedulingTopology schedulingTopology, List<ExecutionVertexID> newExecutionVertices) {
        final Map<ExecutionVertexID, ExecutionSlotSharingGroup> newMap =
                new LocalPreferTaskBalanceSlotSharingStrategy.ExecutionSlotSharingGroupBuilder(
                                schedulingTopology, logicalSlotSharingGroups, coLocationGroups)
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

        essgGroupByTM = initEssgGroupByTM(executionSlotSharingGroupMap.values());
        LOG.info("EssgGroupByTM reset because topology updated {}", essgGroupByTM);
    }

    private Map<ExecutionSlotSharingGroup, LogicalTaskManagerDeployment> initEssgGroupByTM(
            final Collection<ExecutionSlotSharingGroup> executionSlotSharingGroups) {

        List<ExecutionSlotSharingGroup> sortedEssg =
                executionSlotSharingGroups.stream()
                        .distinct()
                        .sorted(Comparator.comparingInt(ExecutionSlotSharingGroup::getIndex))
                        .collect(Collectors.toList());

        Map<ExecutionSlotSharingGroup, LogicalTaskManagerDeployment> essgGroupByTM =
                new HashMap<>();

        for (int i = 0; i < sortedEssg.size(); i += numSlotsPerTaskManager) {
            LogicalTaskManagerDeployment logicalTaskManagerDeployment =
                    new LogicalTaskManagerDeployment();
            int end = Math.min(i + numSlotsPerTaskManager, sortedEssg.size());
            for (int j = i; j < end; j++) {
                logicalTaskManagerDeployment.addEssg(sortedEssg.get(j));
                essgGroupByTM.put(sortedEssg.get(j), logicalTaskManagerDeployment);
            }
        }

        LOG.debug("Initialized essgGroupByTM {}", new HashSet<>(essgGroupByTM.values()));
        return essgGroupByTM;
    }

    static class Factory implements SlotSharingStrategy.Factory {

        @Override
        public SlotSharingStrategy create(
                SchedulingTopology topology,
                Set<SlotSharingGroup> logicalSlotSharingGroups,
                Set<CoLocationGroup> coLocationGroups,
                int numSlotsPerTaskManager) {
            return new LocalPreferTaskBalanceSlotSharingStrategy(
                    topology, logicalSlotSharingGroups, coLocationGroups, numSlotsPerTaskManager);
        }
    }

    private static class ExecutionSlotSharingGroupBuilder {
        private final SchedulingTopology topology;

        private final Map<JobVertexID, SlotSharingGroup> slotSharingGroupMap;
        private final Map<SlotSharingGroupId, SlotSharingGroup> slotSharingGroupIdMapMap;

        private final Map<JobVertexID, CoLocationGroup> coLocationGroupMap;

        private final Map<ExecutionVertexID, ExecutionSlotSharingGroup>
                executionSlotSharingGroupMap;

        final Map<CoLocationConstraint, ExecutionSlotSharingGroup>
                constraintToExecutionSlotSharingGroupMap;

        //        final Map<SlotSharingGroupId, Deque<ExecutionSlotSharingGroup>>
        // executionSlotSharingGroups;

        private final Map<ExecutionSlotSharingGroup, Set<JobVertexID>> assignedJobVerticesForGroups;

        /** Record the {@link ExecutionSlotSharingGroup}s for {@link SlotSharingGroup}s. */
        private final Map<SlotSharingGroupId, List<ExecutionSlotSharingGroup>>
                paralleledExecutionSlotSharingGroupsMap;

        private final Map<ExecutionSlotSharingGroup, Integer> numTaskExecutionSlotSharingGroupMap;

        private int globalEssgIndex = 0;

        private ExecutionSlotSharingGroupBuilder(
                final SchedulingTopology topology,
                final Set<SlotSharingGroup> logicalSlotSharingGroups,
                final Set<CoLocationGroup> coLocationGroups) {

            this.topology = checkNotNull(topology);

            this.slotSharingGroupMap = new HashMap<>();
            this.slotSharingGroupIdMapMap = new HashMap<>();
            this.numTaskExecutionSlotSharingGroupMap = new HashMap<>();
            this.paralleledExecutionSlotSharingGroupsMap =
                    new HashMap<>(slotSharingGroupIdMapMap.size());

            for (SlotSharingGroup slotSharingGroup : logicalSlotSharingGroups) {
                slotSharingGroupIdMapMap.put(
                        slotSharingGroup.getSlotSharingGroupId(), slotSharingGroup);
                for (JobVertexID jobVertexId : slotSharingGroup.getJobVertexIds()) {
                    slotSharingGroupMap.put(jobVertexId, slotSharingGroup);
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
            assignedJobVerticesForGroups = new IdentityHashMap<>();
        }

        /**
         * Build ExecutionSlotSharingGroups for all vertices in the topology. The
         * ExecutionSlotSharingGroup of a vertex is determined in order below:
         *
         * <p>1. create all new groups.
         *
         * <p>2. try finding an existing group of the corresponding co-location constraint.
         *
         * <p>3. try finding an available group by sub-index.
         */
        private Map<ExecutionVertexID, ExecutionSlotSharingGroup> build() {
            final LinkedHashMap<JobVertexID, List<SchedulingExecutionVertex>> allVertices =
                    getExecutionVertices();
            initParalleledExecutionSlotSharingGroupsMap(allVertices);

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
                findAvailableExecutionSlotSharingGroupFor(remaining);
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

            return vertices;
        }

        private ExecutionSlotSharingGroup tryFindAvailableCoLocatedExecutionSlotSharingGroupFor(
                final SchedulingExecutionVertex executionVertex, int parallelism) {
            final ExecutionVertexID executionVertexId = executionVertex.getId();
            executionVertex.getId().getJobVertexId();
            final CoLocationGroup coLocationGroup =
                    coLocationGroupMap.get(executionVertexId.getJobVertexId());
            if (coLocationGroup != null) {
                final CoLocationConstraint constraint =
                        coLocationGroup.getLocationConstraint(executionVertexId.getSubtaskIndex());
                ExecutionSlotSharingGroup executionSlotSharingGroup =
                        constraintToExecutionSlotSharingGroupMap.get(constraint);
                if (Objects.isNull(executionSlotSharingGroup)) {
                    executionSlotSharingGroup =
                            getSlotSharingGroupByIndex(executionVertex, parallelism);
                    constraintToExecutionSlotSharingGroupMap.put(
                            constraint, executionSlotSharingGroup);
                }
                return executionSlotSharingGroup;
            } else {
                return null;
            }
        }

        private SlotSharingGroupId getSlotSharingGroupId(
                final ExecutionVertexID executionVertexId) {
            // slot sharing group of a vertex would never be null in production
            return checkNotNull(slotSharingGroupMap.get(executionVertexId.getJobVertexId()))
                    .getSlotSharingGroupId();
        }

        private ExecutionSlotSharingGroup getSlotSharingGroupByIndex(
                SchedulingExecutionVertex executionVertex, int parallelism) {
            final SlotSharingGroupId slotSharingGroupId =
                    getSlotSharingGroupId(executionVertex.getId());
            List<ExecutionSlotSharingGroup> executionSlotSharingGroups =
                    paralleledExecutionSlotSharingGroupsMap.get(slotSharingGroupId);

            Tuple2<Integer, Integer> indexRange =
                    getIndexRange(
                            executionVertex.getId().getSubtaskIndex(),
                            parallelism,
                            executionSlotSharingGroups.size());
            checkState(
                    indexRange.f0 < indexRange.f1, "ExecutionSlotSharingGroup index out of range");
            int min = Integer.MAX_VALUE;
            ExecutionSlotSharingGroup targetEssg = null;
            for (int i = indexRange.f0; i < indexRange.f1; i++) {
                ExecutionSlotSharingGroup executionSlotSharingGroup =
                        executionSlotSharingGroups.get(i);
                Integer taskNum =
                        Optional.ofNullable(
                                        numTaskExecutionSlotSharingGroupMap.get(
                                                executionSlotSharingGroup))
                                .orElse(0);
                if (taskNum < min) {
                    targetEssg = executionSlotSharingGroup;
                    min = taskNum;
                }
            }

            if (targetEssg == null) {
                LOG.error(
                        "no available group for ev  {}, executionSlotSharingGroups: {}",
                        executionVertex,
                        executionSlotSharingGroups);
                throw new IllegalStateException(
                        "no available group for ev " + executionVertex.getId());
            }

            return targetEssg;
        }

        private void findAvailableExecutionSlotSharingGroupFor(
                final List<SchedulingExecutionVertex> executionVertices) {

            for (SchedulingExecutionVertex executionVertex : executionVertices) {

                ExecutionSlotSharingGroup targetEssg =
                        getSlotSharingGroupByIndex(executionVertex, executionVertices.size());

                numTaskExecutionSlotSharingGroupMap.put(
                        targetEssg,
                        numTaskExecutionSlotSharingGroupMap.getOrDefault(targetEssg, 0) + 1);
                LOG.debug(
                        "find group for ev {} from SlotSharingGroup {}.",
                        executionVertex.getId(),
                        targetEssg);
                addVertexToExecutionSlotSharingGroup(executionVertex, targetEssg);
            }
        }

        private Tuple2<Integer, Integer> getIndexRange(
                int index, int parallelism, int maxParallelism) {

            int start = (index * maxParallelism + parallelism - 1) / parallelism;
            int end = ((index + 1) * maxParallelism + parallelism - 1) / parallelism;
            return Tuple2.of(start, end);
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

        private List<SchedulingExecutionVertex> tryFindOptimalAvailableExecutionSlotSharingGroupFor(
                final List<SchedulingExecutionVertex> executionVertices) {

            final List<SchedulingExecutionVertex> remaining = new ArrayList<>();
            for (SchedulingExecutionVertex executionVertex : executionVertices) {
                ExecutionSlotSharingGroup group =
                        tryFindAvailableCoLocatedExecutionSlotSharingGroupFor(
                                executionVertex, executionVertices.size());

                if (group == null) {
                    remaining.add(executionVertex);
                } else {
                    LOG.debug("find group for ev {} by coLocationGroup.", executionVertex.getId());
                    addVertexToExecutionSlotSharingGroup(executionVertex, group);
                }
            }

            return remaining;
        }

        private void initParalleledExecutionSlotSharingGroupsMap(
                final LinkedHashMap<JobVertexID, List<SchedulingExecutionVertex>> allVertices) {

            allVertices.entrySet().stream()
                    .map(
                            jobVertexExecutionVertices ->
                                    Tuple2.of(
                                            slotSharingGroupMap.get(
                                                    jobVertexExecutionVertices.getKey()),
                                            jobVertexExecutionVertices.getValue().size()))
                    .collect(
                            Collectors.groupingBy(
                                    tuple -> tuple.f0,
                                    Collectors.summarizingInt(tuple -> tuple.f1)))
                    .forEach(
                            (slotSharingGroup, statistics) -> {
                                int slotNum = statistics.getMax();
                                paralleledExecutionSlotSharingGroupsMap.put(
                                        slotSharingGroup.getSlotSharingGroupId(),
                                        createExecutionSlotSharingGroups(
                                                slotSharingGroup, slotNum));
                            });
        }

        private List<ExecutionSlotSharingGroup> createExecutionSlotSharingGroups(
                SlotSharingGroup slotSharingGroup, int slotNum) {
            final List<ExecutionSlotSharingGroup> executionSlotSharingGroups =
                    new ArrayList<>(slotNum);
            for (int i = 0; i < slotNum; i++) {
                final ExecutionSlotSharingGroup executionSlotSharingGroup =
                        new ExecutionSlotSharingGroup();
                executionSlotSharingGroup.setIndex(globalEssgIndex);
                executionSlotSharingGroup.setResourceProfile(slotSharingGroup.getResourceProfile());
                globalEssgIndex++;
                executionSlotSharingGroups.add(i, executionSlotSharingGroup);
                LOG.debug(
                        "Create {}th executionSlotSharingGroup {}.", i, executionSlotSharingGroup);
            }
            return executionSlotSharingGroups;
        }
    }
}
