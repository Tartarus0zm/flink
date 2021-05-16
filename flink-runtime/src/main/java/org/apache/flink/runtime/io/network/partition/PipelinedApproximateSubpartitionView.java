package org.apache.flink.runtime.io.network.partition;

/**
 * PipelinedSubpartitionView for single task failOver.
 */
public class PipelinedApproximateSubpartitionView extends PipelinedSubpartitionView {
	public PipelinedApproximateSubpartitionView(PipelinedSubpartition parent, BufferAvailabilityListener listener) {
		super(parent, listener);
	}

	@Override
	public void releaseAllResources() {
		isReleased.compareAndSet(false, true);
	}
}
