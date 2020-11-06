package org.apache.flink.runtime.jobmaster.failover;

import org.apache.flink.util.FlinkRuntimeException;

import javax.annotation.Nonnull;

import java.util.HashMap;
import java.util.Map;

public class OperationLogManager {
	private final OperationLogStore operationLogStore;
	private final Map<OperationLogType, Replayable> opLogTypeToReplayHandlers = new HashMap<>(1);

	private volatile boolean replaying = false;

	public OperationLogManager(OperationLogStore operationLogStore) {
		this.operationLogStore = operationLogStore;
	}

	public void registerLogHandler(OperationLogType type, Replayable logHandler) {
		opLogTypeToReplayHandlers.put(type, logHandler);
	}

	public void start() {
		operationLogStore.start();
	}

	public void stop() {
		operationLogStore.stop();
	}

	public void clear() {
		operationLogStore.clear();
		replaying = false;
	}

	public boolean isReplaying() {
		return replaying;
	}

	public void writeOpLog(@Nonnull OperationLog opLog) {
		operationLogStore.writeOpLog(opLog);
	}

	public void replay() {
		replaying = true;
		OperationLog opLog;
		while ((opLog = operationLogStore.readOpLog()) != null) {
			Replayable replayHandler = opLogTypeToReplayHandlers.get(opLog.getType());
			if (replayHandler != null) {
				replayHandler.replay(opLog);
			} else {
				throw new FlinkRuntimeException("Can not find replayer for log type " + opLog.getType());
			}
		}
		replaying = false;
	}
}
