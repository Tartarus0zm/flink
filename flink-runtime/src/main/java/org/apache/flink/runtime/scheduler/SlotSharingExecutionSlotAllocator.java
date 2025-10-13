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

import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotProfile;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.jobmanager.scheduler.NoResourceAvailableException;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlot;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotProvider;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequest;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequestBulkChecker;
import org.apache.flink.runtime.jobmaster.slotpool.RequestSlotMatchingStrategy;
import org.apache.flink.runtime.scheduler.SharedSlotProfileRetriever.SharedSlotProfileRetrieverFactory;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.taskexecutor.TaskExecutionInfo;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.update.TaskManagerReservationInfo;
import org.apache.flink.runtime.util.ResourceCounter;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.concurrent.FutureUtils;
import org.apache.flink.util.function.TriConsumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * Allocates {@link LogicalSlot}s from physical shared slots.
 *
 * <p>The allocator maintains a shared slot for each {@link ExecutionSlotSharingGroup}. It allocates
 * a physical slot for the shared slot and then allocates logical slots from it for scheduled tasks.
 * The physical slot is lazily allocated for a shared slot, upon any hosted subtask asking for the
 * shared slot. Each subsequent sharing subtask allocates a logical slot from the existing shared
 * slot. The shared/physical slot can be released only if all the requested logical slots are
 * released or canceled.
 */
class SlotSharingExecutionSlotAllocator implements ExecutionSlotAllocator {
    private static final Logger LOG =
            LoggerFactory.getLogger(SlotSharingExecutionSlotAllocator.class);

    private final PhysicalSlotProvider slotProvider;

    private final boolean slotWillBeOccupiedIndefinitely;

    private final SlotSharingStrategy slotSharingStrategy;

    private final Map<ExecutionSlotSharingGroup, SharedSlot> sharedSlots;

    private final SharedSlotProfileRetrieverFactory sharedSlotProfileRetrieverFactory;

    private final PhysicalSlotRequestBulkChecker bulkChecker;

    private final Time allocationTimeout;

    private final Function<ExecutionVertexID, ResourceProfile> resourceProfileRetriever;

    private final RequestSlotMatchingStrategy requestSlotMatchingStrategy;

    // Indicates whether enable slot advice.
    private Boolean slotAdvice;

    private final ComponentMainThreadExecutor mainThreadExecutor;

    SlotSharingExecutionSlotAllocator(
            PhysicalSlotProvider slotProvider,
            boolean slotWillBeOccupiedIndefinitely,
            SlotSharingStrategy slotSharingStrategy,
            SharedSlotProfileRetrieverFactory sharedSlotProfileRetrieverFactory,
            PhysicalSlotRequestBulkChecker bulkChecker,
            Time allocationTimeout,
            Function<ExecutionVertexID, ResourceProfile> resourceProfileRetriever,
            RequestSlotMatchingStrategy requestSlotMatchingStrategy,
            ComponentMainThreadExecutor mainThreadExecutor) {
        this.slotProvider = checkNotNull(slotProvider);
        this.slotWillBeOccupiedIndefinitely = slotWillBeOccupiedIndefinitely;
        this.slotSharingStrategy = checkNotNull(slotSharingStrategy);
        this.sharedSlotProfileRetrieverFactory = checkNotNull(sharedSlotProfileRetrieverFactory);
        this.bulkChecker = checkNotNull(bulkChecker);
        this.allocationTimeout = checkNotNull(allocationTimeout);
        this.resourceProfileRetriever = checkNotNull(resourceProfileRetriever);
        this.mainThreadExecutor = checkNotNull(mainThreadExecutor);
        this.sharedSlots = new IdentityHashMap<>();
        this.requestSlotMatchingStrategy = requestSlotMatchingStrategy;

        this.slotProvider.disableBatchSlotRequestTimeoutCheck();
        this.slotAdvice = null;
    }

    @Override
    public Map<ExecutionAttemptID, ExecutionSlotAssignment> allocateSlotsFor(
            List<ExecutionAttemptID> executionAttemptIds) {

        final Map<ExecutionVertexID, ExecutionAttemptID> vertexIdToExecutionId = new HashMap<>();
        executionAttemptIds.forEach(
                executionId ->
                        vertexIdToExecutionId.put(executionId.getExecutionVertexId(), executionId));

        checkState(
                vertexIdToExecutionId.size() == executionAttemptIds.size(),
                "SlotSharingExecutionSlotAllocator does not support one execution vertex to have multiple concurrent executions");

        final List<ExecutionVertexID> vertexIds =
                executionAttemptIds.stream()
                        .map(ExecutionAttemptID::getExecutionVertexId)
                        .collect(Collectors.toList());

        return allocateSlotsForVertices(vertexIds).stream()
                .collect(
                        Collectors.toMap(
                                vertexAssignment ->
                                        vertexIdToExecutionId.get(
                                                vertexAssignment.getExecutionVertexId()),
                                vertexAssignment ->
                                        new ExecutionSlotAssignment(
                                                vertexIdToExecutionId.get(
                                                        vertexAssignment.getExecutionVertexId()),
                                                vertexAssignment.getLogicalSlotFuture())));
    }

    /**
     * Get the advice of slot arrangement in perspective of TaskManager.
     *
     * @return a list of slot set which indicate the containing slot should be deployed in the same
     *     TaskManager
     */
    public List<Set<SlotRequestId>> getSlotArrangementAdvice(
            Map<ExecutionSlotSharingGroup, SlotRequestId> requestToGroup) {
        List<Set<ExecutionSlotSharingGroup>> essgsByTM =
                slotSharingStrategy.getExecutionSlotSharingGroupsByTaskManager();
        if (CollectionUtil.isNullOrEmpty(essgsByTM)
                || requestToGroup.size() != essgsByTM.get(0).size()) {
            LOG.debug(
                    "The execution slot sharing groups size {} is empty or num slot per taskmanager {}"
                            + " not equal to the number of slots requested {}, requestToGroup {}",
                    essgsByTM.size(),
                    essgsByTM.get(0).size(),
                    requestToGroup.size(),
                    requestToGroup);
            return new ArrayList<>();
        }

        // Now same as requestToGroup.values()
        List<Set<SlotRequestId>> slotArrangementAdvice =
                essgsByTM.stream()
                        .map(
                                groupSet ->
                                        groupSet.stream()
                                                .filter(requestToGroup::containsKey)
                                                .map(requestToGroup::get)
                                                .filter(Objects::nonNull)
                                                .collect(Collectors.toSet()))
                        .filter(set -> !set.isEmpty())
                        .collect(Collectors.toList());
        LOG.debug(
                "Slot arrangement advice: {}, scheduling groups: {}",
                slotArrangementAdvice,
                requestToGroup.values());
        return slotArrangementAdvice;
    }

    /**
     * Creates logical {@link SlotExecutionVertexAssignment}s from physical shared slots.
     *
     * <p>The allocation has the following steps:
     *
     * <ol>
     *   <li>Map the executions to {@link ExecutionSlotSharingGroup}s using {@link
     *       SlotSharingStrategy}
     *   <li>Check which {@link ExecutionSlotSharingGroup}s already have shared slot
     *   <li>For all involved {@link ExecutionSlotSharingGroup}s which do not have a shared slot
     *       yet:
     *   <li>Create a {@link SlotProfile} future using {@link SharedSlotProfileRetriever} and then
     *   <li>Allocate a physical slot from the {@link PhysicalSlotProvider}
     *   <li>Create a shared slot based on the returned physical slot futures
     *   <li>Allocate logical slot futures for the executions from all corresponding shared slots.
     *   <li>If a physical slot request fails, associated logical slot requests are canceled within
     *       the shared slot
     *   <li>Generate {@link SlotExecutionVertexAssignment}s based on the logical slot futures and
     *       returns the results.
     * </ol>
     *
     * @param executionVertexIds Execution vertices to allocate slots for
     */
    private List<SlotExecutionVertexAssignment> allocateSlotsForVertices(
            List<ExecutionVertexID> executionVertexIds) {

        SharedSlotProfileRetriever sharedSlotProfileRetriever =
                sharedSlotProfileRetrieverFactory.createFromBulk(new HashSet<>(executionVertexIds));
        Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executionsByGroup =
                executionVertexIds.stream()
                        .collect(
                                Collectors.groupingBy(
                                        slotSharingStrategy::getExecutionSlotSharingGroup));

        Map<ExecutionSlotSharingGroup, SharedSlot> slots = new HashMap<>(executionsByGroup.size());
        Set<ExecutionSlotSharingGroup> groupsToAssign = new HashSet<>(executionsByGroup.keySet());

        Map<ExecutionSlotSharingGroup, SharedSlot> assignedSlots =
                tryAssignExistingSharedSlots(groupsToAssign);
        slots.putAll(assignedSlots);
        groupsToAssign.removeAll(assignedSlots.keySet());

        if (!groupsToAssign.isEmpty()) {
            Map<ExecutionSlotSharingGroup, SharedSlot> allocatedSlots =
                    allocateSharedSlots(groupsToAssign, sharedSlotProfileRetriever);
            slots.putAll(allocatedSlots);
            groupsToAssign.removeAll(allocatedSlots.keySet());
            Preconditions.checkState(groupsToAssign.isEmpty());
        }

        Map<ExecutionVertexID, SlotExecutionVertexAssignment> assignments =
                allocateLogicalSlotsFromSharedSlots(slots, executionsByGroup);
        LOG.info("Finish allocateLogicalSlotsFromSharedSlots.");

        // we need to pass the slots map to the createBulk method instead of using the allocator's
        // 'sharedSlots'
        // because if any physical slots have already failed, their shared slots have been removed
        // from the allocator's 'sharedSlots' by failed logical slots.
        SharingPhysicalSlotRequestBulk bulk = createBulk(slots, executionsByGroup);
        bulkChecker.schedulePendingRequestBulkTimeoutCheck(bulk, allocationTimeout);
        LOG.info("Finished allocateSlotsForExecutionVertexes by CompletableFuture.");
        return executionVertexIds.stream().map(assignments::get).collect(Collectors.toList());
    }

    @Override
    public Map<ExecutionVertexID, LogicalSlot> recoverSharedSlot(
            Map<ExecutionVertexID, TaskExecutionInfo> tasks,
            TaskManagerLocation location,
            TaskManagerGateway taskManagerGateway)
            throws ExecutionException, InterruptedException {
        Set<ExecutionVertexID> executionVertexIds = tasks.keySet();
        Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executionsByGroup =
                executionVertexIds.stream()
                        .collect(
                                Collectors.groupingBy(
                                        slotSharingStrategy::getExecutionSlotSharingGroup));
        LOG.info(
                "Recovering SharedSlots for taskmanager {}, executionsByGroup: {}",
                location,
                executionsByGroup);

        Map<ExecutionSlotSharingGroup, PhysicalSlotRequest.Result> groupToSlot = new HashMap<>();

        // check all ExecutionVertexIDs belongs to the same group share the same physical slot
        for (ExecutionSlotSharingGroup group : executionsByGroup.keySet()) {
            List<ExecutionVertexID> executionVertexIdsForGroup = executionsByGroup.get(group);
            if (!executionVertexIdsForGroup.isEmpty()) {
                TaskExecutionInfo taskExecutionInfo = tasks.get(executionVertexIdsForGroup.get(0));
                PhysicalSlot physicalSlot =
                        slotProvider.recoverPhysicalSlot(
                                taskExecutionInfo.getBoundSlot().getAllocationId());
                if (physicalSlot != null) {
                    PhysicalSlotRequest.Result physicalSlotResult =
                            new PhysicalSlotRequest.Result(
                                    taskExecutionInfo.getSlotRequestId(), physicalSlot);
                    groupToSlot.put(group, physicalSlotResult);
                    LOG.debug("The first slot is {} for group {}", physicalSlotResult, group);
                    Preconditions.checkState(
                            executionVertexIdsForGroup.stream()
                                    .allMatch(
                                            executionVertexID ->
                                                    physicalSlotResult
                                                            .getSlotRequestId()
                                                            .equals(
                                                                    tasks.get(executionVertexID)
                                                                            .getSlotRequestId())),
                            "Not all ExecutionVertexIDs belongs to the same group share the same physical slot");
                } else {
                    LOG.info(
                            "Recovered NULL physical slot with task execution info {}",
                            taskExecutionInfo);
                }
            }
        }

        Map<ExecutionSlotSharingGroup, SharedSlot> allocatedSlots = new HashMap<>();

        groupToSlot.forEach(
                (group, physicalSlotResult) -> {
                    CompletableFuture<PhysicalSlot> physicalSlotFuture = new CompletableFuture<>();
                    PhysicalSlot physicalSlot = physicalSlotResult.getPhysicalSlot();
                    SharedSlot sharedSlot =
                            new SharedSlot(
                                    physicalSlotResult.getSlotRequestId(),
                                    physicalSlot.getResourceProfile(),
                                    group,
                                    physicalSlotFuture,
                                    slotWillBeOccupiedIndefinitely,
                                    this::releaseSharedSlot);
                    physicalSlotFuture.complete(physicalSlot);
                    LOG.debug("Recovered shared slot = {}", sharedSlot);
                    allocatedSlots.put(group, sharedSlot);
                    // TODO adaptive for fine-grained slot sharing group
                    group.setResourceProfile(ResourceProfile.UNKNOWN);
                    Preconditions.checkState(
                            !sharedSlots.containsKey(group),
                            "sharedSlots already contains group " + group);
                    sharedSlots.put(group, sharedSlot);
                });

        Map<ExecutionVertexID, SlotExecutionVertexAssignment> assignments =
                allocateLogicalSlotsFromSharedSlots(allocatedSlots, executionsByGroup);

        Map<ExecutionVertexID, LogicalSlot> logicalSlots = new HashMap<>();

        for (ExecutionVertexID executionVertexId : executionVertexIds) {
            SlotExecutionVertexAssignment assignment = assignments.get(executionVertexId);
            LogicalSlot logicalSlot = assignment.getLogicalSlotFuture().get();
            logicalSlots.put(executionVertexId, logicalSlot);
        }
        LOG.info("Finished recovering logicalSlots for {}.", logicalSlots.keySet());
        return logicalSlots;
    }

    @Override
    public void cancel(ExecutionAttemptID executionAttemptId) {
        cancelLogicalSlotRequest(executionAttemptId.getExecutionVertexId(), null);
    }

    private void cancelLogicalSlotRequest(ExecutionVertexID executionVertexId, Throwable cause) {
        ExecutionSlotSharingGroup executionSlotSharingGroup =
                slotSharingStrategy.getExecutionSlotSharingGroup(executionVertexId);
        checkNotNull(
                executionSlotSharingGroup,
                "There is no ExecutionSlotSharingGroup for ExecutionVertexID " + executionVertexId);
        SharedSlot slot = sharedSlots.get(executionSlotSharingGroup);
        if (slot != null) {
            slot.cancelLogicalSlotRequest(executionVertexId, cause);
        } else {
            LOG.debug(
                    "There is no SharedSlot for ExecutionSlotSharingGroup of ExecutionVertexID {}",
                    executionVertexId);
        }
    }

    @Override
    public void setTaskRestartingOfSlotRequestId(
            ExecutionAttemptID executionAttemptId, boolean taskRestarting) {
        ExecutionVertexID executionVertexId = executionAttemptId.getExecutionVertexId();
        ExecutionSlotSharingGroup executionSlotSharingGroup =
                slotSharingStrategy.getExecutionSlotSharingGroup(executionVertexId);
        checkNotNull(
                executionSlotSharingGroup,
                "Failed to call SlotRequestId#setTaskRestarting caused by no ExecutionSlotSharingGroup for ExecutionVertexID "
                        + executionAttemptId);
        SharedSlot slot = sharedSlots.get(executionSlotSharingGroup);
        if (slot != null) {
            LOG.debug(
                    "Set taskRestarting of SlotRequestId {} to {}",
                    slot.getPhysicalSlotRequestId(),
                    taskRestarting);
            slot.getPhysicalSlotRequestId().setTaskRestarting(taskRestarting);
        } else {
            LOG.debug(
                    "Failed to call SlotRequestId#setTaskRestarting caused by no SharedSlot for ExecutionSlotSharingGroup of ExecutionVertexID {}",
                    executionAttemptId);
        }
    }

    @Override
    public ResourceCounter getRequiredResources() {
        ResourceCounter resourceCounter = ResourceCounter.empty();
        Set<ExecutionSlotSharingGroup> slotSharingGroups =
                slotSharingStrategy.getExecutionSlotSharingGroups();

        for (ExecutionSlotSharingGroup group : slotSharingGroups) {
            resourceCounter =
                    resourceCounter.add(
                            ResourceCounter.withResource(getPhysicalSlotResourceProfile(group), 1));
        }
        return resourceCounter;
    }

    @Override
    public CompletableFuture<Collection<SlotRequestId>> preAllocateSlots(
            ResourceCounter resourceCounter, Time timeout) {
        List<CompletableFuture<PhysicalSlotRequest.Result>> futureList = new ArrayList<>();
        SharedSlotProfileRetriever sharedSlotProfileRetriever =
                sharedSlotProfileRetrieverFactory.createFromBulk(new HashSet<>());

        List<SlotRequestId> slotRequestIds = new ArrayList<>();
        List<PhysicalSlotRequest> physicalSlotRequests = new ArrayList<>();
        for (ResourceProfile resource : resourceCounter.getResources()) {
            for (int i = 0; i < resourceCounter.getResourceCount(resource); i++) {
                SlotRequestId physicalSlotRequestId = new SlotRequestId();
                slotRequestIds.add(physicalSlotRequestId);
                SlotProfile slotProfile =
                        sharedSlotProfileRetriever.getSlotProfile(
                                new ExecutionSlotSharingGroup(), resource, false);
                physicalSlotRequests.add(
                        new PhysicalSlotRequest(
                                physicalSlotRequestId,
                                slotProfile,
                                slotWillBeOccupiedIndefinitely));
            }
        }

        futureList.addAll(slotProvider.allocatePhysicalSlots(physicalSlotRequests).values());
        return FutureUtils.orTimeout(
                        FutureUtils.combineAll(futureList),
                        timeout.toMilliseconds(),
                        TimeUnit.MILLISECONDS,
                        mainThreadExecutor,
                        "Failed to pre-allocate enough slots in time.")
                .handle(
                        (ignored, throwable) -> {
                            if (throwable != null) {
                                Throwable exception =
                                        ExceptionUtils.stripCompletionException(throwable);
                                if (exception instanceof TimeoutException
                                        || exception instanceof NoResourceAvailableException) {
                                    LOG.warn(
                                            "Failed to pre-allocate enough slots in time.",
                                            exception);
                                } else {
                                    Exception error =
                                            new FlinkException(
                                                    "Failed to pre-allocate slots.", exception);
                                    slotRequestIds.forEach(this::releaseSlotForUpdate);
                                    throw new CompletionException(error);
                                }
                            }
                            return slotRequestIds;
                        });
    }

    @Override
    public void releaseSlotForUpdate(SlotRequestId slotRequestId) {
        Preconditions.checkNotNull(slotRequestId);
        slotProvider.cancelSlotRequest(
                slotRequestId, new FlinkException("Release pre-allocated slots."));
    }

    @Override
    public Set<ResourceID> updatePreferredLocations(
            TaskManagerReservationInfo taskManagerReservationInfo,
            Function<ExecutionVertexID, Map<TaskManagerLocation, Long>>
                    vertexStateLocationWeightsRetriever,
            TriConsumer<ExecutionVertexID, TaskManagerLocation, AllocationID>
                    preferredAllocationSetter) {
        Set<ExecutionSlotSharingGroup> sharingGroups =
                slotSharingStrategy.getExecutionSlotSharingGroups();
        Map<ExecutionSlotSharingGroup, Map<TaskManagerLocation, Long>> groupScores =
                new HashMap<>();

        // 1. For each sharing group, calculate the total score for each TaskManagerLocation.
        for (ExecutionSlotSharingGroup group : sharingGroups) {
            Map<TaskManagerLocation, Long> locationScores =
                    groupScores.computeIfAbsent(group, k -> new HashMap<>());
            group.getExecutionVertexIds().stream()
                    .map(vertexStateLocationWeightsRetriever)
                    .forEach(
                            taskManagerScore ->
                                    taskManagerScore.forEach(
                                            (location, score) ->
                                                    locationScores.merge(
                                                            location, score, Long::sum)));
        }

        // 2. Sort the tuple of ExecutionSlotSharingGroup and TaskManagerLocation based on the score
        // in descending order.
        List<Tuple3<ExecutionSlotSharingGroup, TaskManagerLocation, Long>> sortedScores =
                groupScores.entrySet().stream()
                        .flatMap(
                                groupEntry -> {
                                    ExecutionSlotSharingGroup group = groupEntry.getKey();
                                    return groupEntry.getValue().entrySet().stream()
                                            .map(
                                                    locationScoreEntry ->
                                                            new Tuple3<>(
                                                                    group,
                                                                    locationScoreEntry.getKey(),
                                                                    locationScoreEntry.getValue()));
                                })
                        .sorted(
                                Comparator.comparing(
                                                (Tuple3<
                                                                        ExecutionSlotSharingGroup,
                                                                        TaskManagerLocation,
                                                                        Long>
                                                                tuple) -> tuple.f2)
                                        .reversed())
                        .collect(Collectors.toList());

        // 3. Attempt to assign each group to the best possible TaskManagerLocation, considering the
        // availability.
        Set<ExecutionSlotSharingGroup> assignedGroups = new HashSet<>();
        Set<AllocationID> assignedSlots = new HashSet<>();

        Map<ResourceID, Set<AllocationID>> definitivelyReservedTaskManagers =
                taskManagerReservationInfo.getDefinitivelyReservedTaskManagers();
        Map<ResourceID, Set<AllocationID>> potentiallyReservedTaskManagers =
                taskManagerReservationInfo.getPotentiallyReservedTaskManagers();
        int definitivelyReservedTaskManagerCountInPotential =
                taskManagerReservationInfo.getDefinitivelyReservedTaskManagerCountInPotential();
        Set<ResourceID> assignedPossibleTaskManagers = new HashSet<>();

        for (Tuple3<ExecutionSlotSharingGroup, TaskManagerLocation, Long> tuple : sortedScores) {
            ExecutionSlotSharingGroup group = tuple.f0;
            TaskManagerLocation location = tuple.f1;

            if (assignedGroups.contains(group)) {
                continue;
            }

            if (definitivelyReservedTaskManagers.containsKey(location.getResourceID())) {
                if (tryAssignGroupToTaskManager(
                        assignedSlots,
                        group,
                        location,
                        definitivelyReservedTaskManagers.get(location.getResourceID()),
                        preferredAllocationSetter)) {
                    assignedGroups.add(group);
                }
            } else if (potentiallyReservedTaskManagers.containsKey(location.getResourceID())) {
                if (assignedPossibleTaskManagers.contains(location.getResourceID())
                        && tryAssignGroupToTaskManager(
                                assignedSlots,
                                group,
                                location,
                                potentiallyReservedTaskManagers.get(location.getResourceID()),
                                preferredAllocationSetter)) {
                    assignedGroups.add(group);
                } else if (assignedPossibleTaskManagers.size()
                                < definitivelyReservedTaskManagerCountInPotential
                        && tryAssignGroupToTaskManager(
                                assignedSlots,
                                group,
                                location,
                                potentiallyReservedTaskManagers.get(location.getResourceID()),
                                preferredAllocationSetter)) {
                    assignedGroups.add(group);
                    assignedPossibleTaskManagers.add(location.getResourceID());
                }
            }
        }

        // now the assigned possible task managers are definitely available
        Set<ResourceID> reservedTaskManagers =
                new HashSet<>(definitivelyReservedTaskManagers.keySet());
        reservedTaskManagers.addAll(assignedPossibleTaskManagers);

        return reservedTaskManagers;
    }

    private boolean tryAssignGroupToTaskManager(
            Set<AllocationID> assignedSlots,
            ExecutionSlotSharingGroup group,
            TaskManagerLocation taskManagerLocation,
            Set<AllocationID> availableSlots,
            TriConsumer<ExecutionVertexID, TaskManagerLocation, AllocationID>
                    preferredAllocationSetter) {
        for (AllocationID availableSlot : availableSlots) {
            if (assignedSlots.contains(availableSlot)) {
                continue;
            }

            assignGroupToTaskManager(
                    group, taskManagerLocation, availableSlot, preferredAllocationSetter);
            assignedSlots.add(availableSlot);
            return true;
        }
        return false;
    }

    private void assignGroupToTaskManager(
            ExecutionSlotSharingGroup group,
            TaskManagerLocation taskManagerLocation,
            AllocationID allocationId,
            TriConsumer<ExecutionVertexID, TaskManagerLocation, AllocationID>
                    preferredAllocationSetter) {
        LOG.debug("Assign group {} to slot {} on {}", group, allocationId, taskManagerLocation);
        group.getExecutionVertexIds()
                .forEach(
                        id ->
                                preferredAllocationSetter.accept(
                                        id, taskManagerLocation, allocationId));
    }

    protected Map<ExecutionVertexID, SlotExecutionVertexAssignment>
            allocateLogicalSlotsFromSharedSlots(
                    Map<ExecutionSlotSharingGroup, SharedSlot> slots,
                    Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executionsByGroup) {

        Map<ExecutionVertexID, SlotExecutionVertexAssignment> assignments = new HashMap<>();

        for (Map.Entry<ExecutionSlotSharingGroup, List<ExecutionVertexID>> entry :
                executionsByGroup.entrySet()) {
            ExecutionSlotSharingGroup group = entry.getKey();
            List<ExecutionVertexID> executionIds = entry.getValue();

            for (ExecutionVertexID executionId : executionIds) {
                CompletableFuture<LogicalSlot> logicalSlotFuture =
                        slots.get(group).allocateLogicalSlot(executionId);
                SlotExecutionVertexAssignment assignment =
                        new SlotExecutionVertexAssignment(executionId, logicalSlotFuture);
                assignments.put(executionId, assignment);
            }
        }

        return assignments;
    }

    private Map<ExecutionSlotSharingGroup, SharedSlot> tryAssignExistingSharedSlots(
            Set<ExecutionSlotSharingGroup> executionSlotSharingGroups) {
        Map<ExecutionSlotSharingGroup, SharedSlot> assignedSlots =
                new HashMap<>(executionSlotSharingGroups.size());
        for (ExecutionSlotSharingGroup group : executionSlotSharingGroups) {
            SharedSlot sharedSlot = sharedSlots.get(group);
            if (sharedSlot != null) {
                assignedSlots.put(group, sharedSlot);
            }
        }
        return assignedSlots;
    }

    private Map<ExecutionSlotSharingGroup, SharedSlot> allocateSharedSlots(
            Set<ExecutionSlotSharingGroup> executionSlotSharingGroups,
            SharedSlotProfileRetriever sharedSlotProfileRetriever) {

        List<PhysicalSlotRequest> slotRequests = new ArrayList<>();
        Map<ExecutionSlotSharingGroup, SharedSlot> allocatedSlots = new HashMap<>();
        Map<ExecutionSlotSharingGroup, SlotRequestId> groupToSlotRequest = new HashMap<>();

        Map<SlotRequestId, ExecutionSlotSharingGroup> requestToGroup = new HashMap<>();
        Map<SlotRequestId, ResourceProfile> requestToPhysicalResources = new HashMap<>();

        if (slotAdvice == null) {
            slotAdvice =
                    !slotSharingStrategy.getExecutionSlotSharingGroupsByTaskManager().isEmpty();
        }

        for (ExecutionSlotSharingGroup group : executionSlotSharingGroups) {
            SlotRequestId physicalSlotRequestId = new SlotRequestId();
            ResourceProfile physicalSlotResourceProfile = getPhysicalSlotResourceProfile(group);
            SlotProfile slotProfile =
                    sharedSlotProfileRetriever.getSlotProfile(
                            group, physicalSlotResourceProfile, slotAdvice);
            PhysicalSlotRequest request =
                    new PhysicalSlotRequest(
                            physicalSlotRequestId, slotProfile, slotWillBeOccupiedIndefinitely);
            slotRequests.add(request);
            groupToSlotRequest.put(group, physicalSlotRequestId);
            requestToGroup.put(physicalSlotRequestId, group);
            requestToPhysicalResources.put(physicalSlotRequestId, physicalSlotResourceProfile);
        }

        if (slotAdvice) {
            // Notify slot arrangement advice before allocate slots.
            requestSlotMatchingStrategy.notifySlotArrangementAdvice(
                    getSlotArrangementAdvice(groupToSlotRequest));
        }
        Map<SlotRequestId, CompletableFuture<PhysicalSlotRequest.Result>> allocateResult =
                slotProvider.allocatePhysicalSlots(slotRequests);

        Set<SlotRequestId> completedSlotRequests = new HashSet<>();
        allocateResult.forEach(
                (slotRequestId, resultCompletableFuture) -> {
                    ExecutionSlotSharingGroup group = requestToGroup.get(slotRequestId);
                    CompletableFuture<PhysicalSlot> physicalSlotFuture =
                            resultCompletableFuture.thenApply(
                                    PhysicalSlotRequest.Result::getPhysicalSlot);
                    SharedSlot slot =
                            new SharedSlot(
                                    slotRequestId,
                                    requestToPhysicalResources.get(slotRequestId),
                                    group,
                                    physicalSlotFuture,
                                    slotWillBeOccupiedIndefinitely,
                                    this::releaseSharedSlot);
                    allocatedSlots.put(group, slot);
                    Preconditions.checkState(!sharedSlots.containsKey(group));
                    sharedSlots.put(group, slot);
                    if (physicalSlotFuture.isDone()) {
                        completedSlotRequests.add(slotRequestId);
                    }
                });
        // Remove the slot request matched by free slot.
        if (!completedSlotRequests.isEmpty()) {
            LOG.info(
                    "Slot requests {} are allocated by free slots with SlotSelectionStrategy, groups {}.",
                    completedSlotRequests,
                    requestToGroup);
            requestSlotMatchingStrategy.notifyDeleteSlotArrangementAdvice(completedSlotRequests);
        }

        return allocatedSlots;
    }

    protected void releaseSharedSlot(ExecutionSlotSharingGroup executionSlotSharingGroup) {
        releaseSharedSlot(
                executionSlotSharingGroup,
                new FlinkException(
                        "Slot is being returned from SlotSharingExecutionSlotAllocator."));
    }

    protected void releaseSharedSlot(
            ExecutionSlotSharingGroup executionSlotSharingGroup, FlinkException flinkException) {
        SharedSlot slot = sharedSlots.remove(executionSlotSharingGroup);
        Preconditions.checkNotNull(slot);
        Preconditions.checkState(
                slot.isEmpty(),
                "Trying to remove a shared slot with physical request id %s which has assigned logical slots",
                slot.getPhysicalSlotRequestId());
        slotProvider.cancelSlotRequest(slot.getPhysicalSlotRequestId(), flinkException);
    }

    private ResourceProfile getPhysicalSlotResourceProfile(
            ExecutionSlotSharingGroup executionSlotSharingGroup) {
        if (!executionSlotSharingGroup.getResourceProfile().equals(ResourceProfile.UNKNOWN)) {
            return executionSlotSharingGroup.getResourceProfile();
        } else {
            return executionSlotSharingGroup.getExecutionVertexIds().stream()
                    .reduce(
                            ResourceProfile.ZERO,
                            (r, e) -> r.merge(resourceProfileRetriever.apply(e)),
                            ResourceProfile::merge);
        }
    }

    private SharingPhysicalSlotRequestBulk createBulk(
            Map<ExecutionSlotSharingGroup, SharedSlot> slots,
            Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executions) {
        Map<ExecutionSlotSharingGroup, ResourceProfile> pendingRequests =
                executions.keySet().stream()
                        .collect(
                                Collectors.toMap(
                                        group -> group,
                                        group ->
                                                slots.get(group).getPhysicalSlotResourceProfile()));
        SharingPhysicalSlotRequestBulk bulk =
                new SharingPhysicalSlotRequestBulk(
                        executions, pendingRequests, this::cancelLogicalSlotRequest);
        registerPhysicalSlotRequestBulkCallbacks(slots, executions.keySet(), bulk);
        return bulk;
    }

    private static void registerPhysicalSlotRequestBulkCallbacks(
            Map<ExecutionSlotSharingGroup, SharedSlot> slots,
            Iterable<ExecutionSlotSharingGroup> executions,
            SharingPhysicalSlotRequestBulk bulk) {
        for (ExecutionSlotSharingGroup group : executions) {
            CompletableFuture<PhysicalSlot> slotContextFuture =
                    slots.get(group).getSlotContextFuture();
            slotContextFuture.thenAccept(
                    physicalSlot -> bulk.markFulfilled(group, physicalSlot.getAllocationId()));
            slotContextFuture.exceptionally(
                    t -> {
                        // clear the bulk to stop the fulfillability check
                        bulk.clearPendingRequests();
                        return null;
                    });
        }
    }

    /** The slot assignment for an {@link ExecutionVertex}. */
    protected static class SlotExecutionVertexAssignment {

        private final ExecutionVertexID executionVertexId;

        private final CompletableFuture<LogicalSlot> logicalSlotFuture;

        SlotExecutionVertexAssignment(
                ExecutionVertexID executionVertexId,
                CompletableFuture<LogicalSlot> logicalSlotFuture) {
            this.executionVertexId = checkNotNull(executionVertexId);
            this.logicalSlotFuture = checkNotNull(logicalSlotFuture);
        }

        ExecutionVertexID getExecutionVertexId() {
            return executionVertexId;
        }

        CompletableFuture<LogicalSlot> getLogicalSlotFuture() {
            return logicalSlotFuture;
        }
    }
}
