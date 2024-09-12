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

import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;

import java.util.Collection;

/** Interface for handling job recovery. */
public interface JobRecoveryHandler {
    /** Initializes the recovery handler with the job recovery context. */
    void initialize(JobRecoveryContext jobRecoveryContext);

    /** Starts the recovery process. */
    void startRecovering();

    /**
     * Stops the job recovery handler and optionally clean up.
     *
     * @param cleanUp whether to clean up.
     */
    void stop(boolean cleanUp);

    /** Determines whether the job needs to undergo recovery. */
    boolean needRecover();

    /** Determines whether the job is recovering. */
    boolean isRecovering();

    /**
     * Handles the reset event for a collection of execution vertices and records the event for use
     * during future job recovery.
     *
     * @param vertices a collection of execution vertex IDs that have been reset.
     */
    void onExecutionVertexReset(Collection<ExecutionVertexID> vertices);

    /**
     * Records the execution vertex finished event for use during future job recovery.
     *
     * @param executionVertexId the id of the execution vertex is finished.
     */
    void onExecutionFinished(ExecutionVertexID executionVertexId);

    /**
     * Records the scheduling succeeded event thus the streaming job can decide to going to recovery
     * or not.
     */
    void onAllTasksRunningOrFinished();

    /**
     * Records the {@link org.apache.flink.api.common.JobStatus} is going to a globally terminated
     * status, the future job recovery can re-scheduling job directly without recovering.
     */
    void onJobRunIntoUnRecoverable();
}
