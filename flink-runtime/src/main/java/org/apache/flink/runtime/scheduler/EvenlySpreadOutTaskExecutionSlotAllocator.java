package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Allocates {@link LogicalSlot}s from physical shared slots.
 *
 * <p>The allocator maintains a shared slot for each ExecutionSlotSharingGroup.
 * It allocates a physical slot for the shared slot and then allocates logical slots from it for scheduled tasks.
 * The physical slot is lazily allocated for a shared slot, upon any hosted subtask asking for the shared slot.
 * Each subsequent sharing subtask allocates a logical slot from the existing shared slot. The shared/physical slot
 * can be released only if all the requested logical slots are released or canceled.
 */
public class EvenlySpreadOutTaskExecutionSlotAllocator implements ExecutionSlotAllocator {

	@Override
	public List<SlotExecutionVertexAssignment> allocateSlotsFor(
		List<ExecutionVertexSchedulingRequirements> executionVertexSchedulingRequirements) {
		throw new UnsupportedOperationException();
	}

	@Override
	public void cancel(ExecutionVertexID executionVertexId) {

	}

	@Override
	public CompletableFuture<Void> stop() {
		throw new UnsupportedOperationException();
	}
}
