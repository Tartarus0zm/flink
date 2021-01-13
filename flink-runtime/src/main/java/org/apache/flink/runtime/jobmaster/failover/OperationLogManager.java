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

package org.apache.flink.runtime.jobmaster.failover;

import org.apache.flink.util.FlinkRuntimeException;

import javax.annotation.Nonnull;

import java.util.HashMap;
import java.util.Map;

/**
 * Manage operation log, like write, read, and so on.
 */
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
