package org.apache.flink.runtime.jobmaster.failover;

public interface Replayable {
	void replay(OperationLog operationLog);
}
