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

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.executiongraph.utils.SimpleAckingTaskManagerGateway;
import org.apache.flink.runtime.jobmanager.scheduler.NoResourceAvailableException;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlot;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotProvider;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequest;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.concurrent.FutureUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/** A {@link PhysicalSlotProvider} implementation that can be used in tests. */
public class TestingPhysicalSlotProvider implements PhysicalSlotProvider {

    private final Map<SlotRequestId, PhysicalSlotRequest> requests;
    private final Map<SlotRequestId, CompletableFuture<TestingPhysicalSlot>> responses;
    private final Map<SlotRequestId, Throwable> cancellations;
    private final Map<ResourceProfile, List<TestingPhysicalSlot>> freeSlots;
    private final Map<SlotRequestId, TestingPhysicalSlot> reservedSlots;
    private final Set<SlotRequestId> pendingRequests;

    private final Function<ResourceProfile, CompletableFuture<TestingPhysicalSlot>>
            physicalSlotCreator;

    private boolean batchSlotRequestTimeoutCheckEnabled = true;

    private static final ResourceProfile RESOURCE_PROFILE = ResourceProfile.fromResources(3, 5);

    public static TestingPhysicalSlotProvider create(
            Function<ResourceProfile, CompletableFuture<TestingPhysicalSlot>> physicalSlotCreator) {
        return new TestingPhysicalSlotProvider(physicalSlotCreator);
    }

    public static TestingPhysicalSlotProvider createWithInfiniteSlotCreation() {
        return create(
                (resourceProfile) ->
                        CompletableFuture.completedFuture(
                                new TestingPhysicalSlot(resourceProfile, new AllocationID())));
    }

    private TestingPhysicalSlotProvider(
            Function<ResourceProfile, CompletableFuture<TestingPhysicalSlot>> physicalSlotCreator) {
        this.physicalSlotCreator = physicalSlotCreator;

        this.requests = new HashMap<>();
        this.responses = new HashMap<>();
        this.cancellations = new HashMap<>();
        this.freeSlots = new HashMap<>();
        this.reservedSlots = new HashMap<>();
        this.pendingRequests = new HashSet<>();
    }

    public static TestingPhysicalSlotProvider createWithoutImmediatePhysicalSlotCreation() {
        return create((ignored) -> new CompletableFuture<>());
    }

    public static TestingPhysicalSlotProvider createWithFailingPhysicalSlotCreation(Throwable t) {
        return create((ignored) -> FutureUtils.completedExceptionally(t));
    }

    public static TestingPhysicalSlotProvider createWithLimitedAmountOfPhysicalSlots(
            int slotCount) {
        return createWithLimitedAmountOfPhysicalSlots(
                slotCount, new SimpleAckingTaskManagerGateway());
    }

    public static TestingPhysicalSlotProvider createWithLimitedAmountOfPhysicalSlots(
            int slotCount, TaskManagerGateway taskManagerGateway) {
        AtomicInteger availableSlotCount = new AtomicInteger(slotCount);
        return create(
                (resourceProfile) -> {
                    int count = availableSlotCount.getAndDecrement();
                    if (count > 0) {
                        return CompletableFuture.completedFuture(
                                TestingPhysicalSlot.builder()
                                        .withResourceProfile(resourceProfile)
                                        .withTaskManagerGateway(taskManagerGateway)
                                        .build());
                    } else {
                        return FutureUtils.completedExceptionally(
                                new NoResourceAvailableException(
                                        String.format(
                                                "The limit of %d provided slots was reached. No available slots can be provided.",
                                                slotCount)));
                    }
                });
    }

    public static TestingPhysicalSlotProvider createWithInfiniteSlotCreation(
            TaskManagerGateway taskManagerGateway) {
        return create(
                (resourceProfile) ->
                        CompletableFuture.completedFuture(
                                TestingPhysicalSlot.builder()
                                        .withResourceProfile(resourceProfile)
                                        .withTaskManagerGateway(taskManagerGateway)
                                        .build()));
    }

    public static TestingPhysicalSlotProvider createWithLimitedAmountOfPhysicalSlotsForUpdate(
            int slotCount, TaskManagerGateway gateway, TaskManagerLocation location) {
        AtomicInteger availableSlotCount = new AtomicInteger(slotCount);
        return create(
                (resourceProfile) -> {
                    int count = availableSlotCount.getAndDecrement();
                    if (count > 0) {
                        return CompletableFuture.completedFuture(
                                TestingPhysicalSlot.builder()
                                        .withResourceProfile(resourceProfile)
                                        .withTaskManagerGateway(gateway)
                                        .withTaskManagerLocation(location)
                                        .build());
                    } else {
                        return new CompletableFuture<>();
                    }
                });
    }

    public static TestingPhysicalSlotProvider
            createWithLimitedAmountOfPhysicalSlotsAndLastOneFailCreationForUpdate(
                    int slotCount, Throwable throwable, TaskManagerGateway gateway) {
        AtomicInteger availableSlotCount = new AtomicInteger(slotCount);
        AtomicInteger failSlotCount = new AtomicInteger(1);
        return create(
                (resourceProfile) -> {
                    int count = availableSlotCount.getAndDecrement();
                    if (count > 1) {
                        return CompletableFuture.completedFuture(
                                TestingPhysicalSlot.builder()
                                        .withResourceProfile(resourceProfile)
                                        .withTaskManagerGateway(gateway)
                                        .build());
                    } else if (failSlotCount.getAndDecrement() > 0) {
                        return FutureUtils.completedExceptionally(throwable);
                    } else {
                        return new CompletableFuture<>();
                    }
                });
    }

    @Override
    public Map<SlotRequestId, CompletableFuture<PhysicalSlotRequest.Result>> allocatePhysicalSlots(
            Collection<PhysicalSlotRequest> physicalSlotRequests) {
        Map<SlotRequestId, CompletableFuture<PhysicalSlotRequest.Result>> result =
                new HashMap<>(physicalSlotRequests.size());
        for (PhysicalSlotRequest physicalSlotRequest : physicalSlotRequests) {
            SlotRequestId slotRequestId = physicalSlotRequest.getSlotRequestId();
            requests.put(slotRequestId, physicalSlotRequest);
            ResourceProfile profile =
                    physicalSlotRequest.getSlotProfile().getPhysicalSlotResourceProfile();
            List<TestingPhysicalSlot> freeSlotsList =
                    freeSlots.getOrDefault(profile, Collections.emptyList());
            if (freeSlotsList.isEmpty()) {
                final CompletableFuture<TestingPhysicalSlot> resultFuture =
                        physicalSlotCreator.apply(profile);
                responses.put(slotRequestId, resultFuture);
                pendingRequests.add(slotRequestId);
                result.put(
                        slotRequestId,
                        resultFuture.thenApply(
                                physicalSlot -> {
                                    reservedSlots.put(slotRequestId, physicalSlot);
                                    pendingRequests.remove(slotRequestId);
                                    return new PhysicalSlotRequest.Result(
                                            slotRequestId, physicalSlot);
                                }));
            } else {
                TestingPhysicalSlot physicalSlot = freeSlotsList.remove(0);
                if (freeSlotsList.isEmpty()) {
                    freeSlots.remove(profile);
                }
                reservedSlots.put(slotRequestId, physicalSlot);
                result.put(
                        slotRequestId,
                        CompletableFuture.completedFuture(
                                new PhysicalSlotRequest.Result(slotRequestId, physicalSlot)));
            }
        }
        return result;
    }

    @Override
    public void cancelSlotRequest(SlotRequestId slotRequestId, Throwable cause) {
        cancellations.put(slotRequestId, cause);
        Preconditions.checkState(requests.containsKey(slotRequestId));
        if (reservedSlots.containsKey(slotRequestId)) {
            // free slot
            TestingPhysicalSlot physicalSlot = reservedSlots.remove(slotRequestId);
            physicalSlot.releasePayload(new FlinkException("cancel slot request"));
            List<TestingPhysicalSlot> slotList =
                    freeSlots.computeIfAbsent(
                            physicalSlot.getResourceProfile(), k -> new ArrayList<>());
            slotList.add(physicalSlot);
        } else {
            // cancel pending request
            pendingRequests.remove(slotRequestId);
        }
    }

    @Override
    public void disableBatchSlotRequestTimeoutCheck() {
        batchSlotRequestTimeoutCheckEnabled = false;
    }

    @Override
    public PhysicalSlot recoverPhysicalSlot(AllocationID allocationID) {
        return new TestingPhysicalSlot(RESOURCE_PROFILE, allocationID);
    }

    public CompletableFuture<TestingPhysicalSlot> getResultForRequestId(
            SlotRequestId slotRequestId) {
        return getResponses().get(slotRequestId);
    }

    PhysicalSlotRequest getFirstRequestOrFail() {
        return getFirstElementOrFail(requests.values());
    }

    public void awaitAllSlotRequests() {
        getResponses().values().forEach(CompletableFuture::join);
    }

    public Map<SlotRequestId, PhysicalSlotRequest> getRequests() {
        return Collections.unmodifiableMap(requests);
    }

    public CompletableFuture<TestingPhysicalSlot> getFirstResponseOrFail() {
        return getFirstElementOrFail(responses.values());
    }

    public Map<SlotRequestId, CompletableFuture<TestingPhysicalSlot>> getResponses() {
        return Collections.unmodifiableMap(responses);
    }

    public Map<SlotRequestId, Throwable> getCancellations() {
        return Collections.unmodifiableMap(cancellations);
    }

    private static <T> T getFirstElementOrFail(Collection<T> collection) {
        Optional<T> element = collection.stream().findFirst();
        Preconditions.checkState(element.isPresent());
        return element.get();
    }

    boolean isBatchSlotRequestTimeoutCheckEnabled() {
        return batchSlotRequestTimeoutCheckEnabled;
    }

    public Map<ResourceProfile, List<TestingPhysicalSlot>> getFreeSlots() {
        return Collections.unmodifiableMap(freeSlots);
    }

    public Map<SlotRequestId, TestingPhysicalSlot> getReservedSlots() {
        return Collections.unmodifiableMap(reservedSlots);
    }

    public Set<SlotRequestId> getPendingRequests() {
        return Collections.unmodifiableSet(pendingRequests);
    }
}
