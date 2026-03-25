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
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.jobmanager.slots.TaskManagerGateway;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.taskexecutor.TaskExecutionInfo;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.runtime.update.TaskManagerReservationInfo;
import org.apache.flink.runtime.util.ResourceCounter;
import org.apache.flink.util.function.TriConsumer;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/** Component responsible for assigning slots to a collection of {@link Execution}. */
public interface ExecutionSlotAllocator {

    /**
     * Allocate slots for the given executions.
     *
     * @param executionAttemptIds executions to allocate slots for
     * @return Map of slot assignments to the executions
     */
    Map<ExecutionAttemptID, ExecutionSlotAssignment> allocateSlotsFor(
            List<ExecutionAttemptID> executionAttemptIds);

    /**
     * Cancel the ongoing slot request of the given {@link Execution}.
     *
     * @param executionAttemptId identifying the {@link Execution} of which the slot request should
     *     be canceled.
     */
    void cancel(ExecutionAttemptID executionAttemptId);

    /**
     * Recover {@link SharedSlot}s from {@SlotOffer}s reported by taskManagers.
     *
     * @param offers map of executionVertexID and slotOffer reported by tasksmanager.
     * @param location Taskmanager that the slot located
     * @param taskManagerGateway The gateway to talk to the offering TaskExecutor
     * @return Map for executionVertexID and recovered logical slot.
     */
    default Map<ExecutionVertexID, LogicalSlot> recoverSharedSlot(
            Map<ExecutionVertexID, TaskExecutionInfo> offers,
            TaskManagerLocation location,
            TaskManagerGateway taskManagerGateway)
            throws Exception {
        throw new UnsupportedOperationException("Not properly implemented.");
    }

    /**
     * Set the {@link org.apache.flink.runtime.jobmaster.SlotRequestId#setTaskRestarting(boolean)}.
     *
     * @param executionAttemptId identifying the {@link Execution} of which the slot request should
     *     be stamped.
     */
    default void setTaskRestartingOfSlotRequestId(
            ExecutionAttemptID executionAttemptId, boolean taskRestarting) {}

    /**
     * Return the required resources which used for hot-update.
     *
     * <p>Not all allocator implementations support this operation. Callers that only need this for
     * optional features (e.g. TaskGroup expected-replicas annotation) should catch {@link
     * UnsupportedOperationException} and handle it gracefully.
     *
     * @return the resourceCounter.
     * @throws UnsupportedOperationException if the allocator does not track required resources
     */
    default ResourceCounter getRequiredResources() {
        throw new UnsupportedOperationException();
    }

    /**
     * Allocate slots for the given executions because rescale update.
     *
     * @param resourceCounter a counter of resource which required by scale up update.
     * @param timeout the timeout limit of resource request.
     * @return the future which contain the slot request id.
     */
    default CompletableFuture<Collection<SlotRequestId>> preAllocateSlots(
            ResourceCounter resourceCounter, Time timeout) {
        throw new UnsupportedOperationException();
    }

    /**
     * Release slot for rescale update.
     *
     * @param slotRequestId the slot request id.
     */
    default void releaseSlotForUpdate(SlotRequestId slotRequestId) {
        throw new UnsupportedOperationException();
    }

    /**
     * Updates the preferred locations for each ExecutionSlotSharingGroup based on the scores
     * calculated from the state locations of their respective ExecutionVertices. Ensures that no
     * TaskManagerLocation is assigned more slots than the maxSlotsPerTaskManager limit.
     *
     * @param taskManagerReservationInfo A {@link TaskManagerReservationInfo} object containing
     *     information about the * definite and potential availability of task managers, along with
     *     the count of potentially * available task managers that must become available.
     * @return A set of taskManagers that should be reserved when scale down.
     */
    default Set<ResourceID> updatePreferredLocations(
            TaskManagerReservationInfo taskManagerReservationInfo,
            Function<ExecutionVertexID, Map<TaskManagerLocation, Long>>
                    vertexStateLocationWeightsRetriever,
            TriConsumer<ExecutionVertexID, TaskManagerLocation, AllocationID>
                    preferredAllocationSetter) {
        throw new UnsupportedOperationException();
    }
}
