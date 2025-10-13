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
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotProfileTestingUtils;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.concurrent.ManuallyTriggeredComponentMainThreadExecutor;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.jobmaster.slotpool.DummyPayload;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequest;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequestBulkChecker;
import org.apache.flink.runtime.jobmaster.slotpool.SimpleRequestSlotMatchingStrategy;
import org.apache.flink.runtime.scheduler.SharedSlotProfileRetriever.SharedSlotProfileRetrieverFactory;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.taskexecutor.TaskExecutionInfo;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.util.TestLogger;
import org.apache.flink.util.function.BiConsumerWithException;

import org.assertj.core.api.Assertions;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import static org.apache.flink.runtime.executiongraph.ExecutionGraphTestUtils.createExecutionAttemptId;
import static org.apache.flink.runtime.executiongraph.ExecutionGraphTestUtils.createRandomExecutionVertexId;

/** A collection of utility methods for testing the {@link ExecutionSlotAllocator}. */
public class ExecutionSlotAllocatorTestingUtils extends TestLogger {
    protected static final Time ALLOCATION_TIMEOUT = Time.milliseconds(100L);
    protected static final ResourceProfile RESOURCE_PROFILE = ResourceProfile.fromResources(3, 5);

    protected static final ExecutionVertexID EV1 = createRandomExecutionVertexId();
    protected static final ExecutionVertexID EV2 = createRandomExecutionVertexId();
    protected static final ExecutionVertexID EV3 = createRandomExecutionVertexId();
    protected static final ExecutionVertexID EV4 = createRandomExecutionVertexId();

    public static void testSlotWillBeOccupiedIndefinitely(
            boolean slotWillBeOccupiedIndefinitely, Class<ExecutionSlotAllocator> clazz)
            throws ExecutionException, InterruptedException {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1)
                        .setSlotWillBeOccupiedIndefinitely(slotWillBeOccupiedIndefinitely)
                        .build(clazz);
        context.allocateSlotsFor(EV1);

        PhysicalSlotRequest slotRequest = context.getSlotProvider().getFirstRequestOrFail();
        Assertions.assertThat(slotRequest.willSlotBeOccupiedIndefinitely())
                .isEqualTo(slotWillBeOccupiedIndefinitely);

        TestingPhysicalSlot physicalSlot =
                context.getSlotProvider().getResponses().get(slotRequest.getSlotRequestId()).get();
        Assertions.assertThat(physicalSlot.getPayload()).isNotNull();
        Assertions.assertThat(physicalSlot.getPayload().willOccupySlotIndefinitely())
                .isEqualTo(slotWillBeOccupiedIndefinitely);
    }

    protected static void testLogicalSlotRequestCancellationOrRelease(
            boolean completePhysicalSlotFutureManually,
            boolean cancelsPhysicalSlotRequestAndRemovesSharedSlot,
            BiConsumerWithException<AllocationContext, ExecutionSlotAssignment, Exception>
                    cancelOrReleaseAction,
            Class<? extends ExecutionSlotAllocator> clazz)
            throws Exception {
        AllocationContext.Builder allocationContextBuilder =
                AllocationContext.newBuilder().addGroup(EV1, EV2, EV3);
        if (completePhysicalSlotFutureManually) {
            allocationContextBuilder.withPhysicalSlotProvider(
                    TestingPhysicalSlotProvider.createWithoutImmediatePhysicalSlotCreation());
        }
        AllocationContext context = allocationContextBuilder.build(clazz);

        Map<ExecutionAttemptID, ExecutionSlotAssignment> assignments =
                context.allocateSlotsFor(EV1, EV2);
        Assertions.assertThat(context.getSlotProvider().getRequests()).hasSize(1);

        // cancel or release only one sharing logical slots
        cancelOrReleaseAction.accept(context, getAssignmentByExecutionVertexId(assignments, EV1));
        Map<ExecutionAttemptID, ExecutionSlotAssignment> assignmentsAfterOneCancellation =
                context.allocateSlotsFor(EV1, EV2);
        // there should be no more physical slot allocations, as the first logical slot reuses the
        // previous shared slot
        Assertions.assertThat(context.getSlotProvider().getRequests()).hasSize(1);

        // cancel or release all sharing logical slots
        for (ExecutionSlotAssignment assignment : assignmentsAfterOneCancellation.values()) {
            cancelOrReleaseAction.accept(context, assignment);
        }
        SlotRequestId slotRequestId =
                context.getSlotProvider().getFirstRequestOrFail().getSlotRequestId();
        Assertions.assertThat(
                        context.getSlotProvider().getCancellations().containsKey(slotRequestId))
                .isEqualTo(cancelsPhysicalSlotRequestAndRemovesSharedSlot);

        context.allocateSlotsFor(EV3);
        // there should be one more physical slot allocation if the first allocation should be
        // removed with all logical slots
        int expectedNumberOfRequests = cancelsPhysicalSlotRequestAndRemovesSharedSlot ? 2 : 1;
        Assertions.assertThat(context.getSlotProvider().getRequests())
                .hasSize(expectedNumberOfRequests);
    }

    protected static void releaseLogicalSlot(LogicalSlot slot) {
        slot.tryAssignPayload(new DummyPayload(CompletableFuture.completedFuture(null)));
        slot.releaseSlot(new Throwable());
    }

    protected static List<ExecutionVertexID> getAssignIds(
            Collection<ExecutionSlotAssignment> assignments) {
        return assignments.stream()
                .map(ExecutionSlotAssignment::getExecutionAttemptId)
                .map(ExecutionAttemptID::getExecutionVertexId)
                .collect(Collectors.toList());
    }

    protected static AllocationContext createBulkCheckerContextWithEv12GroupAndEv3Group(
            PhysicalSlotRequestBulkChecker bulkChecker,
            Class<? extends ExecutionSlotAllocator> clazz) {
        return AllocationContext.newBuilder()
                .addGroup(EV1, EV2)
                .addGroup(EV3)
                .withBulkChecker(bulkChecker)
                .withPhysicalSlotProvider(
                        TestingPhysicalSlotProvider.createWithoutImmediatePhysicalSlotCreation())
                .build(clazz);
    }

    protected static ResourceProfile fulfilOneOfTwoSlotRequestsAndGetPendingProfile(
            AllocationContext context, AllocationID allocationId) {
        Map<SlotRequestId, PhysicalSlotRequest> requests = context.getSlotProvider().getRequests();
        List<SlotRequestId> slotRequestIds = new ArrayList<>(requests.keySet());
        Assertions.assertThat(slotRequestIds).hasSize(2);
        SlotRequestId slotRequestId1 = slotRequestIds.get(0);
        SlotRequestId slotRequestId2 = slotRequestIds.get(1);
        context.getSlotProvider()
                .getResultForRequestId(slotRequestId1)
                .complete(TestingPhysicalSlot.builder().withAllocationID(allocationId).build());
        return requests.get(slotRequestId2).getSlotProfile().getPhysicalSlotResourceProfile();
    }

    protected static ExecutionSlotAssignment getAssignmentByExecutionVertexId(
            Map<ExecutionAttemptID, ExecutionSlotAssignment> assignments,
            ExecutionVertexID executionVertexId) {
        return assignments.entrySet().stream()
                .filter(entry -> entry.getKey().getExecutionVertexId().equals(executionVertexId))
                .map(Map.Entry::getValue)
                .collect(Collectors.toList())
                .get(0);
    }

    static class AllocationContext {
        private final TestingPhysicalSlotProvider slotProvider;
        private final TestingSlotSharingStrategy slotSharingStrategy;
        private final ExecutionSlotAllocator allocator;
        private final TestingSharedSlotProfileRetrieverFactory slotProfileRetrieverFactory;

        public AllocationContext(
                TestingPhysicalSlotProvider slotProvider,
                TestingSlotSharingStrategy slotSharingStrategy,
                ExecutionSlotAllocator allocator,
                TestingSharedSlotProfileRetrieverFactory slotProfileRetrieverFactory) {
            this.slotProvider = slotProvider;
            this.slotSharingStrategy = slotSharingStrategy;
            this.allocator = allocator;
            this.slotProfileRetrieverFactory = slotProfileRetrieverFactory;
        }

        protected ExecutionSlotAllocator getAllocator() {
            return allocator;
        }

        protected Map<ExecutionAttemptID, ExecutionSlotAssignment> allocateSlotsFor(
                ExecutionVertexID... ids) {
            return allocator.allocateSlotsFor(
                    Arrays.stream(ids)
                            .map(
                                    executionVertexId ->
                                            createExecutionAttemptId(executionVertexId, 0))
                            .collect(Collectors.toList()));
        }

        protected Map<ExecutionVertexID, LogicalSlot> recoverSharedSlot(
                Map<ExecutionVertexID, TaskExecutionInfo> offers,
                TaskManagerLocation location,
                TaskManagerGateway taskManagerGateway)
                throws Exception {
            return allocator.recoverSharedSlot(offers, location, taskManagerGateway);
        }

        protected TestingSlotSharingStrategy getSlotSharingStrategy() {
            return slotSharingStrategy;
        }

        protected TestingPhysicalSlotProvider getSlotProvider() {
            return slotProvider;
        }

        protected TestingSharedSlotProfileRetrieverFactory getSlotProfileRetrieverFactory() {
            return slotProfileRetrieverFactory;
        }

        protected static AllocationContext.Builder newBuilder() {
            return new AllocationContext.Builder();
        }

        protected static class Builder {
            private final Map<ExecutionVertexID[], ResourceProfile> groups = new HashMap<>();
            private boolean slotWillBeOccupiedIndefinitely = false;
            private PhysicalSlotRequestBulkChecker bulkChecker =
                    new TestingPhysicalSlotRequestBulkChecker();
            private final ComponentMainThreadExecutor mainThreadExecutor =
                    new ManuallyTriggeredComponentMainThreadExecutor(Thread.currentThread());

            protected TestingPhysicalSlotProvider physicalSlotProvider =
                    TestingPhysicalSlotProvider.createWithInfiniteSlotCreation();

            protected AllocationContext.Builder addGroup(ExecutionVertexID... group) {
                groups.put(group, ResourceProfile.UNKNOWN);
                return this;
            }

            protected AllocationContext.Builder addGroupAndResource(
                    ResourceProfile resourceProfile, ExecutionVertexID... group) {
                groups.put(group, resourceProfile);
                return this;
            }

            protected AllocationContext.Builder setSlotWillBeOccupiedIndefinitely(
                    boolean slotWillBeOccupiedIndefinitely) {
                this.slotWillBeOccupiedIndefinitely = slotWillBeOccupiedIndefinitely;
                return this;
            }

            protected AllocationContext.Builder withBulkChecker(
                    PhysicalSlotRequestBulkChecker bulkChecker) {
                this.bulkChecker = bulkChecker;
                return this;
            }

            protected AllocationContext.Builder withPhysicalSlotProvider(
                    TestingPhysicalSlotProvider physicalSlotProvider) {
                this.physicalSlotProvider = physicalSlotProvider;
                return this;
            }

            protected AllocationContext build(Class<? extends ExecutionSlotAllocator> clazz) {
                TestingSharedSlotProfileRetrieverFactory sharedSlotProfileRetrieverFactory =
                        new TestingSharedSlotProfileRetrieverFactory();
                TestingSlotSharingStrategy slotSharingStrategy =
                        TestingSlotSharingStrategy.createWithGroupsAndResources(groups);
                SlotSharingExecutionSlotAllocator allocator;
                if (clazz.equals(SlotSharingExecutionSlotAllocator.class)) {
                    allocator =
                            new SlotSharingExecutionSlotAllocator(
                                    physicalSlotProvider,
                                    slotWillBeOccupiedIndefinitely,
                                    slotSharingStrategy,
                                    sharedSlotProfileRetrieverFactory,
                                    bulkChecker,
                                    ALLOCATION_TIMEOUT,
                                    executionVertexID -> RESOURCE_PROFILE,
                                    SimpleRequestSlotMatchingStrategy.INSTANCE,
                                    mainThreadExecutor);
                } else if (clazz.equals(EvenlySpreadOutTaskExecutionSlotAllocator.class)) {
                    allocator =
                            new EvenlySpreadOutTaskExecutionSlotAllocator(
                                    physicalSlotProvider,
                                    slotWillBeOccupiedIndefinitely,
                                    slotSharingStrategy,
                                    sharedSlotProfileRetrieverFactory,
                                    bulkChecker,
                                    ALLOCATION_TIMEOUT,
                                    executionVertexID -> RESOURCE_PROFILE,
                                    3,
                                    SimpleRequestSlotMatchingStrategy.INSTANCE,
                                    mainThreadExecutor);
                } else {
                    throw new RuntimeException(
                            "unknown type ExecutionSlotAllocator " + clazz.getName());
                }
                return new AllocationContext(
                        physicalSlotProvider,
                        slotSharingStrategy,
                        allocator,
                        sharedSlotProfileRetrieverFactory);
            }
        }
    }

    static class TestingSlotSharingStrategy implements SlotSharingStrategy {
        private final Map<ExecutionVertexID, ExecutionSlotSharingGroup> executionSlotSharingGroups;

        public TestingSlotSharingStrategy(
                Map<ExecutionVertexID, ExecutionSlotSharingGroup> executionSlotSharingGroups) {
            this.executionSlotSharingGroups = executionSlotSharingGroups;
        }

        @Override
        public ExecutionSlotSharingGroup getExecutionSlotSharingGroup(
                ExecutionVertexID executionVertexId) {
            return executionSlotSharingGroups.get(executionVertexId);
        }

        @Override
        public Set<ExecutionSlotSharingGroup> getExecutionSlotSharingGroups() {
            return new HashSet<>(executionSlotSharingGroups.values());
        }

        @Override
        public List<Set<ExecutionSlotSharingGroup>> getExecutionSlotSharingGroupsByTaskManager() {
            return Collections.singletonList(new HashSet<>(executionSlotSharingGroups.values()));
        }

        protected static TestingSlotSharingStrategy createWithGroupsAndResources(
                Map<ExecutionVertexID[], ResourceProfile> groupAndResources) {
            Map<ExecutionVertexID, ExecutionSlotSharingGroup> executionSlotSharingGroups =
                    new HashMap<>();
            for (Map.Entry<ExecutionVertexID[], ResourceProfile> groupAndResource :
                    groupAndResources.entrySet()) {
                ExecutionSlotSharingGroup executionSlotSharingGroup =
                        new ExecutionSlotSharingGroup();
                executionSlotSharingGroup.setResourceProfile(groupAndResource.getValue());
                for (ExecutionVertexID executionVertexId : groupAndResource.getKey()) {
                    executionSlotSharingGroup.addVertex(executionVertexId);
                    executionSlotSharingGroups.put(executionVertexId, executionSlotSharingGroup);
                }
            }
            return new TestingSlotSharingStrategy(executionSlotSharingGroups);
        }
    }

    static class TestingSharedSlotProfileRetrieverFactory
            implements SharedSlotProfileRetrieverFactory {
        private final List<Set<ExecutionVertexID>> askedBulks;
        private final List<ExecutionSlotSharingGroup> askedGroups;

        private TestingSharedSlotProfileRetrieverFactory() {
            this.askedBulks = new ArrayList<>();
            this.askedGroups = new ArrayList<>();
        }

        @Override
        public SharedSlotProfileRetriever createFromBulk(Set<ExecutionVertexID> bulk) {
            askedBulks.add(bulk);
            return (group, resourceProfile, slotAdvice) -> {
                askedGroups.add(group);
                return SlotProfileTestingUtils.noLocality(resourceProfile);
            };
        }

        public List<Set<ExecutionVertexID>> getAskedBulks() {
            return Collections.unmodifiableList(askedBulks);
        }

        public List<ExecutionSlotSharingGroup> getAskedGroups() {
            return Collections.unmodifiableList(askedGroups);
        }
    }
}
