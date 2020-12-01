package org.apache.flink.runtime.jobmaster.slotpool;

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;

import java.util.Collection;
import java.util.Set;

class PhysicalSlotRequestBulkWithTimestamp implements PhysicalSlotRequestBulk {
	private final PhysicalSlotRequestBulk physicalSlotRequestBulk;

	private long unfulfillableTimestamp = Long.MAX_VALUE;

	PhysicalSlotRequestBulkWithTimestamp(PhysicalSlotRequestBulk physicalSlotRequestBulk) {
		this.physicalSlotRequestBulk = physicalSlotRequestBulk;
	}

	void markFulfillable() {
		unfulfillableTimestamp = Long.MAX_VALUE;
	}

	void markUnfulfillable(final long currentTimestamp) {
		if (isFulfillable()) {
			unfulfillableTimestamp = currentTimestamp;
		}
	}

	long getUnfulfillableSince() {
		return unfulfillableTimestamp;
	}

	private boolean isFulfillable() {
		return unfulfillableTimestamp == Long.MAX_VALUE;
	}

	@Override
	public Collection<ResourceProfile> getPendingRequests() {
		return physicalSlotRequestBulk.getPendingRequests();
	}

	@Override
	public Set<AllocationID> getAllocationIdsOfFulfilledRequests() {
		return physicalSlotRequestBulk.getAllocationIdsOfFulfilledRequests();
	}

	@Override
	public void cancel(Throwable cause) {
		physicalSlotRequestBulk.cancel(cause);
	}
}
