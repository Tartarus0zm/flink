package org.apache.flink.runtime.jobmaster.failover;

import javax.annotation.Nonnull;

interface OperationLogStore {
	void start();

	void stop();

	void clear();

	void writeOpLog(@Nonnull OperationLog opLog);

	OperationLog readOpLog();
}
