package org.apache.flink.runtime.jobmaster.failover;

import javax.annotation.Nonnull;

/**
 * Dummy {@link OperationLogStore} implementation that does nothing.
 */
public class DummyOperationLogStore implements OperationLogStore {

	@Override
	public void start() { }

	@Override
	public void stop() { }

	@Override
	public void clear() { }

	@Override
	public void writeOpLog(@Nonnull OperationLog opLog) { }

	@Override
	public OperationLog readOpLog() {
		return null;
	}
}
