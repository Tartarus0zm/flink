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

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.shuffle.ShuffleMaster;

import javax.annotation.Nullable;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/** Context for job recovery. */
public interface JobRecoveryContext {

    /**
     * Retrieves a set of vertices that need to be restarted. If result consumption is considered
     * (`basedOnResultConsumable` is true), the set will include all downstream vertices that have
     * finished and upstream vertices that have missed partitions. Otherwise, only include
     * downstream finished vertices.
     *
     * @param vertexId The ID of the vertex from which to compute the restart set.
     * @param considerResultConsumable Indicates whether to consider result partition consumption
     *     while computing the vertices needing restart.
     * @return A set of vertex IDs that need to be restarted.
     */
    Set<ExecutionVertexID> getTasksNeedingRestart(
            ExecutionVertexID vertexId, boolean considerResultConsumable);

    /**
     * Provides the {@code ExecutionGraph} associated with the job.
     *
     * @return The execution graph.
     */
    ExecutionGraph getExecutionGraph();

    /**
     * Provides the {@code ShuffleMaster} associated with the job.
     *
     * @return The shuffle master.
     */
    ShuffleMaster<?> getShuffleMaster();

    /**
     * Provides the main thread executor.
     *
     * @return The main thread executor.
     */
    ComponentMainThreadExecutor getMainThreadExecutor();

    /**
     * Resets vertices specified by their IDs during recovery process.
     *
     * @param verticesToReset The set of vertices that require resetting.
     */
    void resetVerticesInRecovering(Set<ExecutionVertexID> verticesToReset) throws Exception;

    /**
     * Notifies the recovery finished.
     *
     * @param jobVerticesWithUnRecoveredCoordinators A set of job vertex Ids is associated with job
     *     vertices whose operatorCoordinators did not successfully recover their state. If any
     *     execution within these job vertices needs to be restarted in the future, all other
     *     executions within the same job vertex must also be restarted to ensure the consistency
     *     and correctness of the state.
     */
    void onRecoveringFinished(@Nullable Set<JobVertexID> jobVerticesWithUnRecoveredCoordinators);

    /** Notifies the recovery failed. */
    void onRecoveringFailed();

    /**
     * Trigger job failure.
     *
     * @param cause the exception that caused failing job
     * @param timestamp timestamp the failing job started
     * @param failureLabels completableFuture to enrich failure with labels
     */
    void failJob(
            Throwable cause, long timestamp, CompletableFuture<Map<String, String>> failureLabels);

    /**
     * Handle missing tasks when in master failure recovery.
     *
     * @param tasksMissing list of missing tasks
     */
    void onTasksMissing(Set<ExecutionVertexID> tasksMissing);

    /**
     * Handle unknown tasks when in master failure recovery.
     *
     * @param jobID the job identifier of a job.
     * @param unknownTasks list of unknown tasks grouped by TaskManager
     */
    void onTasksUnknown(JobID jobID, Map<ResourceID, Set<ExecutionAttemptID>> unknownTasks);

    /**
     * Recover regions scheduled in master failure recovering.
     *
     * @param verticesRecovered vertices recovered in master failure recovering.
     */
    void recoverScheduledRegions(Set<ExecutionVertexID> verticesRecovered);

    /** Callback for scheduler behaviour when all tasks running or finished. */
    void onAllTasksRunningOrFinished();

    /**
     * Check all tasks in graph are in running or finished state.
     *
     * @return true if all tasks in graph are in running or finished state
     */
    boolean isAllTasksRunningOrFinished();
}
