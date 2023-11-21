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
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.jobmaster.TestingPayload;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequest;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequestBulk;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;

import org.assertj.core.api.Assertions;
import org.junit.Test;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/** Test suite for {@link EvenlySpreadOutTaskExecutionSlotAllocator}. */
public class EvenlySpreadOutTaskExecutionSlotAllocatorTest
        extends ExecutionSlotAllocatorTestingUtils {

    @Test
    public void testSlotProfileRequestAskedBulkAndGroup() {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2)
                        .build(EvenlySpreadOutTaskExecutionSlotAllocator.class);
        ExecutionSlotSharingGroup executionSlotSharingGroup =
                context.getSlotSharingStrategy().getExecutionSlotSharingGroup(EV1);

        context.allocateSlotsFor(EV1, EV2);

        List<Set<ExecutionVertexID>> askedBulks =
                context.getSlotProfileRetrieverFactory().getAskedBulks();
        assertThat(askedBulks, hasSize(1));
        assertThat(askedBulks.get(0), containsInAnyOrder(EV1, EV2));
        assertThat(
                context.getSlotProfileRetrieverFactory().getAskedGroups(),
                containsInAnyOrder(executionSlotSharingGroup));
    }

    @Test
    public void testSlotRequestProfile() {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2, EV3)
                        .build(EvenlySpreadOutTaskExecutionSlotAllocator.class);
        ResourceProfile physicalsSlotResourceProfile = RESOURCE_PROFILE.multiply(3);

        context.allocateSlotsFor(EV1, EV2);

        Optional<PhysicalSlotRequest> slotRequest =
                context.getSlotProvider().getRequests().values().stream().findFirst();
        assertThat(slotRequest.isPresent(), is(true));
        slotRequest.ifPresent(
                r ->
                        assertThat(
                                r.getSlotProfile().getPhysicalSlotResourceProfile(),
                                equalTo(physicalsSlotResourceProfile)));
    }

    @Test
    public void testAllocatePhysicalSlotForNewSharedSlot() {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2)
                        .addGroup(EV3, EV4)
                        .build(EvenlySpreadOutTaskExecutionSlotAllocator.class);

        Map<ExecutionAttemptID, ExecutionSlotAssignment> executionVertexAssignments =
                context.allocateSlotsFor(EV1, EV2, EV3, EV4);
        Collection<ExecutionVertexID> assignIds = getAssignIds(executionVertexAssignments.values());
        assertThat(assignIds, containsInAnyOrder(EV1, EV2, EV3, EV4));
        assertThat(context.getSlotProvider().getRequests().keySet(), hasSize(2));
    }

    @Test
    public void testAllocateLogicalSlotFromAvailableSharedSlot() {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2)
                        .build(EvenlySpreadOutTaskExecutionSlotAllocator.class);

        context.allocateSlotsFor(EV1);
        Map<ExecutionAttemptID, ExecutionSlotAssignment> executionVertexAssignments =
                context.allocateSlotsFor(EV2);
        Collection<ExecutionVertexID> assignIds = getAssignIds(executionVertexAssignments.values());

        // execution 0 from the first allocateSlotsFor call and execution 1 from the second
        // allocateSlotsFor call
        // share a slot, therefore only one physical slot allocation should happen
        assertThat(assignIds, containsInAnyOrder(EV2));
        assertThat(context.getSlotProvider().getRequests().keySet(), hasSize(1));
    }

    @Test
    public void testDuplicateAllocationDoesNotRecreateLogicalSlotFuture()
            throws ExecutionException, InterruptedException {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1)
                        .build(EvenlySpreadOutTaskExecutionSlotAllocator.class);

        ExecutionSlotAssignment assignment1 =
                getAssignmentByExecutionVertexId(context.allocateSlotsFor(EV1), EV1);
        ExecutionSlotAssignment assignment2 =
                getAssignmentByExecutionVertexId(context.allocateSlotsFor(EV1), EV1);

        assertThat(
                assignment1.getLogicalSlotFuture().get()
                        == assignment2.getLogicalSlotFuture().get(),
                is(true));
    }

    @Test
    public void testFailedPhysicalSlotRequestFailsLogicalSlotFuturesAndRemovesSharedSlot() {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1)
                        .withPhysicalSlotProvider(
                                TestingPhysicalSlotProvider
                                        .createWithoutImmediatePhysicalSlotCreation())
                        .build(EvenlySpreadOutTaskExecutionSlotAllocator.class);
        CompletableFuture<LogicalSlot> logicalSlotFuture =
                getAssignmentByExecutionVertexId(context.allocateSlotsFor(EV1), EV1)
                        .getLogicalSlotFuture();
        SlotRequestId slotRequestId =
                context.getSlotProvider().getFirstRequestOrFail().getSlotRequestId();
        assertThat(logicalSlotFuture.isDone(), is(false));
        context.getSlotProvider()
                .getResponses()
                .get(slotRequestId)
                .completeExceptionally(new Throwable());
        Assertions.assertThat(logicalSlotFuture).isCompletedExceptionally();

        // next allocation allocates new shared slot
        context.allocateSlotsFor(EV1);
        Assertions.assertThat(context.getSlotProvider().getRequests()).hasSize(2);
    }

    @Test
    public void testSlotWillBeOccupiedIndefinitelyFalse()
            throws ExecutionException, InterruptedException {
        testSlotWillBeOccupiedIndefinitely(false);
    }

    @Test
    public void testSlotWillBeOccupiedIndefinitelyTrue()
            throws ExecutionException, InterruptedException {
        testSlotWillBeOccupiedIndefinitely(true);
    }

    private static void testSlotWillBeOccupiedIndefinitely(boolean slotWillBeOccupiedIndefinitely)
            throws ExecutionException, InterruptedException {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1)
                        .setSlotWillBeOccupiedIndefinitely(slotWillBeOccupiedIndefinitely)
                        .build(EvenlySpreadOutTaskExecutionSlotAllocator.class);
        context.allocateSlotsFor(EV1);

        PhysicalSlotRequest slotRequest = context.getSlotProvider().getFirstRequestOrFail();
        assertThat(
                slotRequest.willSlotBeOccupiedIndefinitely(), is(slotWillBeOccupiedIndefinitely));

        TestingPhysicalSlot physicalSlot =
                context.getSlotProvider().getResponses().get(slotRequest.getSlotRequestId()).get();
        assertThat(physicalSlot.getPayload(), notNullValue());
    }

    @Test
    public void testReturningLogicalSlotsRemovesSharedSlot() throws Exception {
        // physical slot request is completed and completes logical requests
        testLogicalSlotRequestCancellationOrRelease(
                false,
                true,
                (context, assignment) -> assignment.getLogicalSlotFuture().get().releaseSlot(null),
                EvenlySpreadOutTaskExecutionSlotAllocator.class);
    }

    @Test
    public void testLogicalSlotCancelsPhysicalSlotRequestAndRemovesSharedSlot() throws Exception {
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
                },
                EvenlySpreadOutTaskExecutionSlotAllocator.class);
    }

    @Test
    public void
            testCompletedLogicalSlotCancelationDoesNotCancelPhysicalSlotRequestAndDoesNotRemoveSharedSlot()
                    throws Exception {
        // physical slot request is completed and completes logical requests
        testLogicalSlotRequestCancellationOrRelease(
                false,
                false,
                (context, assignment) -> {
                    context.getAllocator().cancel(assignment.getExecutionAttemptId());
                    assignment.getLogicalSlotFuture().get();
                },
                EvenlySpreadOutTaskExecutionSlotAllocator.class);
    }

    @Test
    public void testPhysicalSlotReleaseLogicalSlots()
            throws ExecutionException, InterruptedException {
        AllocationContext context =
                AllocationContext.newBuilder()
                        .addGroup(EV1, EV2)
                        .build(EvenlySpreadOutTaskExecutionSlotAllocator.class);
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

        assertThat(
                payloads.stream().allMatch(payload -> payload.getTerminalStateFuture().isDone()),
                is(false));
        assertThat(physicalSlot.getPayload(), notNullValue());
        physicalSlot.getPayload().release(new Throwable());
        assertThat(
                payloads.stream().allMatch(payload -> payload.getTerminalStateFuture().isDone()),
                is(true));

        assertThat(
                context.getSlotProvider().getCancellations().containsKey(slotRequestId), is(true));

        context.allocateSlotsFor(EV1, EV2);
        // there should be one more physical slot allocation, as the first allocation should be
        // removed after releasing all logical slots
        assertThat(context.getSlotProvider().getRequests().keySet(), hasSize(2));
    }

    @Test
    public void testSchedulePendingRequestBulkTimeoutCheck() {
        TestingPhysicalSlotRequestBulkChecker bulkChecker =
                new TestingPhysicalSlotRequestBulkChecker();
        AllocationContext context =
                createBulkCheckerContextWithEv12GroupAndEv3Group(
                        bulkChecker, EvenlySpreadOutTaskExecutionSlotAllocator.class);

        context.allocateSlotsFor(EV1, EV3);
        PhysicalSlotRequestBulk bulk = bulkChecker.getBulk();

        assertThat(bulk.getPendingRequests(), hasSize(2));
        assertThat(
                bulk.getPendingRequests(),
                containsInAnyOrder(RESOURCE_PROFILE.multiply(2), RESOURCE_PROFILE));
        assertThat(bulk.getAllocationIdsOfFulfilledRequests(), hasSize(0));
        assertThat(bulkChecker.getTimeout(), is(ALLOCATION_TIMEOUT));
    }

    @Test
    public void testRequestFulfilledInBulk() {
        TestingPhysicalSlotRequestBulkChecker bulkChecker =
                new TestingPhysicalSlotRequestBulkChecker();
        AllocationContext context =
                createBulkCheckerContextWithEv12GroupAndEv3Group(
                        bulkChecker, EvenlySpreadOutTaskExecutionSlotAllocator.class);

        context.allocateSlotsFor(EV1, EV3);
        AllocationID allocationId = new AllocationID();
        ResourceProfile pendingSlotResourceProfile =
                fulfilOneOfTwoSlotRequestsAndGetPendingProfile(context, allocationId);
        PhysicalSlotRequestBulk bulk = bulkChecker.getBulk();

        assertThat(bulk.getPendingRequests(), hasSize(1));
        assertThat(bulk.getPendingRequests(), containsInAnyOrder(pendingSlotResourceProfile));
        assertThat(bulk.getAllocationIdsOfFulfilledRequests(), hasSize(1));
        assertThat(bulk.getAllocationIdsOfFulfilledRequests(), containsInAnyOrder(allocationId));
    }

    @Test
    public void testRequestBulkCancel() {
        TestingPhysicalSlotRequestBulkChecker bulkChecker =
                new TestingPhysicalSlotRequestBulkChecker();
        AllocationContext context =
                createBulkCheckerContextWithEv12GroupAndEv3Group(
                        bulkChecker, EvenlySpreadOutTaskExecutionSlotAllocator.class);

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

        assertThat(context.getSlotProvider().getRequests().values(), hasSize(3));
        // either EV1 or EV3 logical slot future is fulfilled before cancellation
        assertThat(ev1failed != ev3failed, is(true));
        assertThat(
                getAssignmentByExecutionVertexId(assignments2, EV2)
                        .getLogicalSlotFuture()
                        .isCompletedExceptionally(),
                is(false));
    }

    @Test
    public void testBulkClearIfPhysicalSlotRequestFails() {
        TestingPhysicalSlotRequestBulkChecker bulkChecker =
                new TestingPhysicalSlotRequestBulkChecker();
        AllocationContext context =
                createBulkCheckerContextWithEv12GroupAndEv3Group(
                        bulkChecker, EvenlySpreadOutTaskExecutionSlotAllocator.class);

        context.allocateSlotsFor(EV1, EV3);
        SlotRequestId slotRequestId =
                context.getSlotProvider().getFirstRequestOrFail().getSlotRequestId();
        context.getSlotProvider()
                .getResultForRequestId(slotRequestId)
                .completeExceptionally(new Throwable());
        PhysicalSlotRequestBulk bulk = bulkChecker.getBulk();

        Assertions.assertThat(bulk.getPendingRequests()).isEmpty();
    }
}
