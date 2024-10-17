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
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotProfile;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionGraphID;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.jobmaster.TestingPayload;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequest;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequestBulk;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.taskexecutor.TaskExecutionInfo;
import org.apache.flink.runtime.taskexecutor.slot.SlotOffer;
import org.apache.flink.runtime.taskmanager.LocalTaskManagerLocation;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.function.BiConsumerWithException;

import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import static org.apache.flink.runtime.jobmaster.slotpool.SlotPoolTestUtils.createTaskManagerGateway;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test suite for {@link SlotSharingExecutionSlotAllocator}. */
class SlotSharingExecutionSlotAllocatorTest extends ExecutionSlotAllocatorTestingUtils {

    @Test
    void testSlotProfileRequestAskedBulkAndGroup() {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2)
                        .build(SlotSharingExecutionSlotAllocator.class);
        ExecutionSlotSharingGroup executionSlotSharingGroup =
                context.getSlotSharingStrategy().getExecutionSlotSharingGroup(EV1);

        context.allocateSlotsFor(EV1, EV2);

        List<Set<ExecutionVertexID>> askedBulks =
                context.getSlotProfileRetrieverFactory().getAskedBulks();
        assertThat(askedBulks).hasSize(1);
        assertThat(askedBulks.get(0)).containsExactlyInAnyOrder(EV1, EV2);
        assertThat(context.getSlotProfileRetrieverFactory().getAskedGroups())
                .containsExactly(executionSlotSharingGroup);
    }

    @Test
    void testSlotRequestProfile() {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2, EV3)
                        .build(SlotSharingExecutionSlotAllocator.class);
        ResourceProfile physicalsSlotResourceProfile = RESOURCE_PROFILE.multiply(3);

        context.allocateSlotsFor(EV1, EV2);

        Optional<PhysicalSlotRequest> slotRequest =
                context.getSlotProvider().getRequests().values().stream().findFirst();
        assertThat(slotRequest).isPresent();
        assertThat(slotRequest.get().getSlotProfile().getPhysicalSlotResourceProfile())
                .isEqualTo(physicalsSlotResourceProfile);
    }

    @Test
    void testAllocatePhysicalSlotForNewSharedSlot() {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2)
                        .addGroup(EV3, EV4)
                        .build(SlotSharingExecutionSlotAllocator.class);

        Map<ExecutionAttemptID, ExecutionSlotAssignment> executionSlotAssignments =
                context.allocateSlotsFor(EV1, EV2, EV3, EV4);
        Collection<ExecutionVertexID> assignIds = getAssignIds(executionSlotAssignments.values());

        assertThat(assignIds).containsExactlyInAnyOrder(EV1, EV2, EV3, EV4);
        assertThat(context.getSlotProvider().getRequests()).hasSize(2);
    }

    @Test
    void testAllocateLogicalSlotFromAvailableSharedSlot() {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2)
                        .build(SlotSharingExecutionSlotAllocator.class);

        context.allocateSlotsFor(EV1);
        Map<ExecutionAttemptID, ExecutionSlotAssignment> executionSlotAssignments =
                context.allocateSlotsFor(EV2);
        Collection<ExecutionVertexID> assignIds = getAssignIds(executionSlotAssignments.values());

        // execution 0 from the first allocateSlotsFor call and execution 1 from the second
        // allocateSlotsFor call
        // share a slot, therefore only one physical slot allocation should happen
        assertThat(assignIds).containsExactly(EV2);
        assertThat(context.getSlotProvider().getRequests()).hasSize(1);
    }

    @Test
    void testDuplicateAllocationDoesNotRecreateLogicalSlotFuture()
            throws ExecutionException, InterruptedException {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1)
                        .build(SlotSharingExecutionSlotAllocator.class);

        ExecutionSlotAssignment assignment1 =
                getAssignmentByExecutionVertexId(context.allocateSlotsFor(EV1), EV1);
        ExecutionSlotAssignment assignment2 =
                getAssignmentByExecutionVertexId(context.allocateSlotsFor(EV1), EV1);

        assertThat(assignment1.getLogicalSlotFuture().get())
                .isSameAs(assignment2.getLogicalSlotFuture().get());
    }

    @Test
    void testFailedPhysicalSlotRequestFailsLogicalSlotFuturesAndRemovesSharedSlot() {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1)
                        .withPhysicalSlotProvider(
                                TestingPhysicalSlotProvider
                                        .createWithoutImmediatePhysicalSlotCreation())
                        .build(SlotSharingExecutionSlotAllocator.class);
        CompletableFuture<LogicalSlot> logicalSlotFuture =
                getAssignmentByExecutionVertexId(context.allocateSlotsFor(EV1), EV1)
                        .getLogicalSlotFuture();
        SlotRequestId slotRequestId =
                context.getSlotProvider().getFirstRequestOrFail().getSlotRequestId();

        assertThat(logicalSlotFuture).isNotDone();
        context.getSlotProvider()
                .getResponses()
                .get(slotRequestId)
                .completeExceptionally(new Throwable());
        assertThat(logicalSlotFuture).isCompletedExceptionally();

        // next allocation allocates new shared slot
        context.allocateSlotsFor(EV1);
        assertThat(context.getSlotProvider().getRequests()).hasSize(2);
    }

    @Test
    void testSlotWillBeOccupiedIndefinitelyFalse() throws ExecutionException, InterruptedException {
        testSlotWillBeOccupiedIndefinitely(false);
    }

    @Test
    void testSlotWillBeOccupiedIndefinitelyTrue() throws ExecutionException, InterruptedException {
        testSlotWillBeOccupiedIndefinitely(true);
    }

    private static void testSlotWillBeOccupiedIndefinitely(boolean slotWillBeOccupiedIndefinitely)
            throws ExecutionException, InterruptedException {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1)
                        .setSlotWillBeOccupiedIndefinitely(slotWillBeOccupiedIndefinitely)
                        .build(SlotSharingExecutionSlotAllocator.class);
        context.allocateSlotsFor(EV1);

        PhysicalSlotRequest slotRequest = context.getSlotProvider().getFirstRequestOrFail();
        assertThat(slotRequest.willSlotBeOccupiedIndefinitely())
                .isEqualTo(slotWillBeOccupiedIndefinitely);

        TestingPhysicalSlot physicalSlot =
                context.getSlotProvider().getResponses().get(slotRequest.getSlotRequestId()).get();
        assertThat(physicalSlot.getPayload()).isNotNull();
        assertThat(physicalSlot.getPayload().willOccupySlotIndefinitely())
                .isEqualTo(slotWillBeOccupiedIndefinitely);
    }

    @Test
    void testReturningLogicalSlotsRemovesSharedSlot() throws Exception {
        // physical slot request is completed and completes logical requests
        testLogicalSlotRequestCancellationOrRelease(
                false,
                true,
                (context, assignment) -> assignment.getLogicalSlotFuture().get().releaseSlot(null));
    }

    @Test
    void testLogicalSlotCancelsPhysicalSlotRequestAndRemovesSharedSlot() throws Exception {
        // physical slot request is not completed and does not complete logical requests
        testLogicalSlotRequestCancellationOrRelease(
                true,
                true,
                (context, assignment) -> {
                    context.getAllocator().cancel(assignment.getExecutionAttemptId());
                    assertThatThrownBy(
                                    () -> {
                                        context.getAllocator()
                                                .cancel(assignment.getExecutionAttemptId());
                                        assignment.getLogicalSlotFuture().get();
                                    })
                            .as("The logical future must finish with the cancellation exception.")
                            .hasCauseInstanceOf(CancellationException.class);
                });
    }

    @Test
    void
            testCompletedLogicalSlotCancelationDoesNotCancelPhysicalSlotRequestAndDoesNotRemoveSharedSlot()
                    throws Exception {
        // physical slot request is completed and completes logical requests
        testLogicalSlotRequestCancellationOrRelease(
                false,
                false,
                (context, assignment) -> {
                    context.getAllocator().cancel(assignment.getExecutionAttemptId());
                    assignment.getLogicalSlotFuture().get();
                });
    }

    private static void testLogicalSlotRequestCancellationOrRelease(
            boolean completePhysicalSlotFutureManually,
            boolean cancelsPhysicalSlotRequestAndRemovesSharedSlot,
            BiConsumerWithException<AllocationContext, ExecutionSlotAssignment, Exception>
                    cancelOrReleaseAction)
            throws Exception {
        AllocationContext.Builder allocationContextBuilder =
                AllocationContext.newBuilder().addGroup(EV1, EV2, EV3);
        if (completePhysicalSlotFutureManually) {
            allocationContextBuilder.withPhysicalSlotProvider(
                    TestingPhysicalSlotProvider.createWithoutImmediatePhysicalSlotCreation());
        }
        AllocationContext context =
                allocationContextBuilder.build(SlotSharingExecutionSlotAllocator.class);

        Map<ExecutionAttemptID, ExecutionSlotAssignment> assignments =
                context.allocateSlotsFor(EV1, EV2);
        assertThat(context.getSlotProvider().getRequests()).hasSize(1);

        // cancel or release only one sharing logical slots
        cancelOrReleaseAction.accept(context, getAssignmentByExecutionVertexId(assignments, EV1));
        Map<ExecutionAttemptID, ExecutionSlotAssignment> assignmentsAfterOneCancellation =
                context.allocateSlotsFor(EV1, EV2);
        // there should be no more physical slot allocations, as the first logical slot reuses the
        // previous shared slot
        assertThat(context.getSlotProvider().getRequests()).hasSize(1);

        // cancel or release all sharing logical slots
        for (ExecutionSlotAssignment assignment : assignmentsAfterOneCancellation.values()) {
            cancelOrReleaseAction.accept(context, assignment);
        }
        SlotRequestId slotRequestId =
                context.getSlotProvider().getFirstRequestOrFail().getSlotRequestId();
        assertThat(context.getSlotProvider().getCancellations().containsKey(slotRequestId))
                .isEqualTo(cancelsPhysicalSlotRequestAndRemovesSharedSlot);

        context.allocateSlotsFor(EV3);
        // there should be one more physical slot allocation if the first allocation should be
        // removed with all logical slots
        int expectedNumberOfRequests = cancelsPhysicalSlotRequestAndRemovesSharedSlot ? 2 : 1;
        assertThat(context.getSlotProvider().getRequests()).hasSize(expectedNumberOfRequests);
    }

    @Test
    void testPhysicalSlotReleaseLogicalSlots() throws ExecutionException, InterruptedException {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2)
                        .build(SlotSharingExecutionSlotAllocator.class);
        Map<ExecutionAttemptID, ExecutionSlotAssignment> assignments =
                context.allocateSlotsFor(EV1, EV2);
        List<TestingPayload> payloads =
                assignments.values().stream()
                        .map(
                                assignment -> {
                                    TestingPayload payload = new TestingPayload();
                                    assignment
                                            .getLogicalSlotFuture()
                                            .thenAccept(
                                                    logicalSlot ->
                                                            logicalSlot.tryAssignPayload(payload));
                                    return payload;
                                })
                        .collect(Collectors.toList());
        SlotRequestId slotRequestId =
                context.getSlotProvider().getFirstRequestOrFail().getSlotRequestId();
        TestingPhysicalSlot physicalSlot = context.getSlotProvider().getFirstResponseOrFail().get();

        assertThat(payloads.stream().allMatch(payload -> payload.getTerminalStateFuture().isDone()))
                .isFalse();
        assertThat(physicalSlot.getPayload()).isNotNull();
        physicalSlot.getPayload().release(new Throwable());
        assertThat(payloads.stream().allMatch(payload -> payload.getTerminalStateFuture().isDone()))
                .isTrue();

        assertThat(context.getSlotProvider().getCancellations()).containsKey(slotRequestId);

        context.allocateSlotsFor(EV1, EV2);
        // there should be one more physical slot allocation, as the first allocation should be
        // removed after releasing all logical slots
        assertThat(context.getSlotProvider().getRequests()).hasSize(2);
    }

    @Test
    void testSchedulePendingRequestBulkTimeoutCheck() {
        TestingPhysicalSlotRequestBulkChecker bulkChecker =
                new TestingPhysicalSlotRequestBulkChecker();
        AllocationContext context =
                createBulkCheckerContextWithEv12GroupAndEv3Group(
                        bulkChecker, SlotSharingExecutionSlotAllocator.class);

        context.allocateSlotsFor(EV1, EV3);
        PhysicalSlotRequestBulk bulk = bulkChecker.getBulk();

        assertThat(bulk.getPendingRequests()).hasSize(2);
        assertThat(bulk.getPendingRequests())
                .containsExactlyInAnyOrder(RESOURCE_PROFILE.multiply(2), RESOURCE_PROFILE);
        assertThat(bulk.getAllocationIdsOfFulfilledRequests()).isEmpty();
        assertThat(bulkChecker.getTimeout()).isEqualTo(ALLOCATION_TIMEOUT);
    }

    @Test
    void testRequestFulfilledInBulk() {
        TestingPhysicalSlotRequestBulkChecker bulkChecker =
                new TestingPhysicalSlotRequestBulkChecker();
        AllocationContext context =
                createBulkCheckerContextWithEv12GroupAndEv3Group(
                        bulkChecker, SlotSharingExecutionSlotAllocator.class);

        context.allocateSlotsFor(EV1, EV3);
        AllocationID allocationId = new AllocationID();
        ResourceProfile pendingSlotResourceProfile =
                fulfilOneOfTwoSlotRequestsAndGetPendingProfile(context, allocationId);
        PhysicalSlotRequestBulk bulk = bulkChecker.getBulk();

        assertThat(bulk.getPendingRequests()).hasSize(1);
        assertThat(bulk.getPendingRequests()).containsExactly(pendingSlotResourceProfile);
        assertThat(bulk.getAllocationIdsOfFulfilledRequests()).hasSize(1);
        assertThat(bulk.getAllocationIdsOfFulfilledRequests()).containsExactly(allocationId);
    }

    @Test
    void testRequestBulkCancel() {
        TestingPhysicalSlotRequestBulkChecker bulkChecker =
                new TestingPhysicalSlotRequestBulkChecker();
        AllocationContext context =
                createBulkCheckerContextWithEv12GroupAndEv3Group(
                        bulkChecker, SlotSharingExecutionSlotAllocator.class);

        // allocate 2 physical slots for 2 groups
        Map<ExecutionAttemptID, ExecutionSlotAssignment> assignments1 =
                context.allocateSlotsFor(EV1, EV3);
        fulfilOneOfTwoSlotRequestsAndGetPendingProfile(context, new AllocationID());
        PhysicalSlotRequestBulk bulk1 = bulkChecker.getBulk();
        Map<ExecutionAttemptID, ExecutionSlotAssignment> assignments2 =
                context.allocateSlotsFor(EV2);

        // cancelling of (EV1, EV3) releases assignments1 and only one physical slot for EV3
        // the second physical slot is held by sharing EV2 from the next bulk
        bulk1.cancel(new Throwable());

        // return completed logical slot to clear shared slot and release physical slot
        assertThat(assignments1).hasSize(2);
        CompletableFuture<LogicalSlot> ev1slot =
                getAssignmentByExecutionVertexId(assignments1, EV1).getLogicalSlotFuture();
        boolean ev1failed = ev1slot.isCompletedExceptionally();
        CompletableFuture<LogicalSlot> ev3slot =
                getAssignmentByExecutionVertexId(assignments1, EV3).getLogicalSlotFuture();
        boolean ev3failed = ev3slot.isCompletedExceptionally();
        LogicalSlot slot = ev1failed ? ev3slot.join() : ev1slot.join();
        releaseLogicalSlot(slot);

        // EV3 needs again a physical slot, therefore there are 3 requests overall
        context.allocateSlotsFor(EV1, EV3);

        assertThat(context.getSlotProvider().getRequests()).hasSize(3);
        // either EV1 or EV3 logical slot future is fulfilled before cancellation
        assertThat(ev1failed).isNotEqualTo(ev3failed);
        assertThat(assignments2).hasSize(1);
        assertThat(getAssignmentByExecutionVertexId(assignments2, EV2).getLogicalSlotFuture())
                .isNotCompletedExceptionally();
    }

    @Test
    void testBulkClearIfPhysicalSlotRequestFails() {
        TestingPhysicalSlotRequestBulkChecker bulkChecker =
                new TestingPhysicalSlotRequestBulkChecker();
        AllocationContext context =
                createBulkCheckerContextWithEv12GroupAndEv3Group(
                        bulkChecker, SlotSharingExecutionSlotAllocator.class);

        context.allocateSlotsFor(EV1, EV3);
        SlotRequestId slotRequestId =
                context.getSlotProvider().getFirstRequestOrFail().getSlotRequestId();
        context.getSlotProvider()
                .getResultForRequestId(slotRequestId)
                .completeExceptionally(new Throwable());
        PhysicalSlotRequestBulk bulk = bulkChecker.getBulk();

        assertThat(bulk.getPendingRequests()).isEmpty();
    }

    @Test
    void failLogicalSlotsIfPhysicalSlotIsFailed() {
        final TestingPhysicalSlotRequestBulkChecker bulkChecker =
                new TestingPhysicalSlotRequestBulkChecker();
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2)
                        .withBulkChecker(bulkChecker)
                        .withPhysicalSlotProvider(
                                TestingPhysicalSlotProvider.createWithFailingPhysicalSlotCreation(
                                        new FlinkException("test failure")))
                        .build(SlotSharingExecutionSlotAllocator.class);

        final Map<ExecutionAttemptID, ExecutionSlotAssignment> allocatedSlots =
                context.allocateSlotsFor(EV1, EV2);

        for (ExecutionSlotAssignment allocatedSlot : allocatedSlots.values()) {
            assertThat(allocatedSlot.getLogicalSlotFuture()).isCompletedExceptionally();
        }

        assertThat(bulkChecker.getBulk().getPendingRequests()).isEmpty();

        final Set<SlotRequestId> requests = context.getSlotProvider().getRequests().keySet();
        assertThat(context.getSlotProvider().getCancellations().keySet()).isEqualTo(requests);
    }

    @Test
    void testSlotRequestProfileFromExecutionSlotSharingGroup() {
        final ResourceProfile resourceProfile1 = ResourceProfile.fromResources(1, 10);
        final ResourceProfile resourceProfile2 = ResourceProfile.fromResources(2, 20);
        final AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroupAndResource(resourceProfile1, EV1, EV3)
                        .addGroupAndResource(resourceProfile2, EV2, EV4)
                        .build(SlotSharingExecutionSlotAllocator.class);

        context.allocateSlotsFor(EV1, EV2);
        assertThat(context.getSlotProvider().getRequests()).hasSize(2);

        assertThat(
                        context.getSlotProvider().getRequests().values().stream()
                                .map(PhysicalSlotRequest::getSlotProfile)
                                .map(SlotProfile::getPhysicalSlotResourceProfile)
                                .collect(Collectors.toList()))
                .containsExactlyInAnyOrder(resourceProfile1, resourceProfile2);
    }

    @Test
    void testSlotProviderBatchSlotRequestTimeoutCheckIsDisabled() {
        final AllocationContext context =
                AllocationContext.newBuilder().build(SlotSharingExecutionSlotAllocator.class);
        assertThat(context.getSlotProvider().isBatchSlotRequestTimeoutCheckEnabled()).isFalse();
    }

    @Test
    void testRecoverSharedSlots() throws Exception {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2)
                        .build(SlotSharingExecutionSlotAllocator.class);

        Map<ExecutionVertexID, TaskExecutionInfo> slotOffers = new HashMap<>();
        ResourceID resourceId = ResourceID.generate();
        ExecutionGraphID executionGraphID = new ExecutionGraphID();
        AllocationID allocationID = new AllocationID();

        // EV1 and EV2 belongs to the same group, so share the same slot
        SlotOffer slotOffer = new SlotOffer(allocationID, 1, ResourceProfile.ANY);
        SlotRequestId slotRequestId = new SlotRequestId();
        TaskExecutionInfo taskExecutionInfo1 =
                new TaskExecutionInfo(
                        resourceId,
                        ExecutionState.RUNNING,
                        System.currentTimeMillis(),
                        new ExecutionAttemptID(executionGraphID, EV1, 0),
                        slotOffer,
                        null,
                        null,
                        slotRequestId,
                        Collections.emptyMap());

        TaskExecutionInfo taskExecutionInfo2 =
                new TaskExecutionInfo(
                        resourceId,
                        ExecutionState.RUNNING,
                        System.currentTimeMillis(),
                        new ExecutionAttemptID(executionGraphID, EV2, 0),
                        slotOffer,
                        null,
                        null,
                        slotRequestId,
                        Collections.emptyMap());

        slotOffers.put(EV1, taskExecutionInfo1);
        slotOffers.put(EV2, taskExecutionInfo2);
        final TaskManagerLocation taskManager = new LocalTaskManagerLocation();

        Map<ExecutionVertexID, LogicalSlot> recoveredSlots =
                context.recoverSharedSlot(slotOffers, taskManager, createTaskManagerGateway(null));
        recoveredSlots.forEach(
                (executionVertexID, logicalSlot) -> {
                    assertThat(logicalSlot.getAllocationId()).isEqualTo(allocationID);
                });
    }
}
