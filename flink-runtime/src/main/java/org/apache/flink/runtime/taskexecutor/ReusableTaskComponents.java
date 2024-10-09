/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.taskexecutor;

import org.apache.flink.runtime.jobmaster.JobMasterGateway;
import org.apache.flink.runtime.taskexecutor.rpc.RpcCheckpointResponder;
import org.apache.flink.runtime.taskexecutor.rpc.RpcGlobalAggregateManager;
import org.apache.flink.runtime.taskexecutor.rpc.RpcPartitionStateChecker;

import javax.annotation.Nonnull;

import java.util.Objects;

/**
 * Components need to be reused by taskManager when associating with new master after master
 * failover.
 */
public class ReusableTaskComponents {
    private final TaskExecutor.TaskManagerActionsImpl taskManagerActions;
    private final RpcCheckpointResponder checkpointResponder;
    private final RpcPartitionStateChecker partitionStateChecker;
    private final RpcGlobalAggregateManager globalAggregateManager;

    public ReusableTaskComponents(
            @Nonnull final TaskExecutor.TaskManagerActionsImpl taskManagerActions,
            @Nonnull final RpcCheckpointResponder checkpointResponder,
            @Nonnull final RpcGlobalAggregateManager globalAggregateManager,
            @Nonnull final RpcPartitionStateChecker partitionStateChecker) {
        this.taskManagerActions = taskManagerActions;
        this.checkpointResponder = checkpointResponder;
        this.partitionStateChecker = partitionStateChecker;
        this.globalAggregateManager = globalAggregateManager;
    }

    public TaskExecutor.TaskManagerActionsImpl getTaskManagerActions() {
        return taskManagerActions;
    }

    public RpcCheckpointResponder getCheckpointResponder() {
        return checkpointResponder;
    }

    public RpcPartitionStateChecker getPartitionStateChecker() {
        return partitionStateChecker;
    }

    public RpcGlobalAggregateManager getGlobalAggregateManager() {
        return globalAggregateManager;
    }

    /**
     * Notify the the components {@link JobMasterGateway} changed if new master recovered from
     * failure, then tasks will communicate through the new master gateway.
     *
     * @param jobMasterGateway the new master gateway
     */
    void updateJobMasterGateway(final JobMasterGateway jobMasterGateway) {
        taskManagerActions.notifyJobMasterGatewayChanged(jobMasterGateway);
        checkpointResponder.notifyCheckpointCoordinatorGatewayChanged(jobMasterGateway);
        partitionStateChecker.notifyJobMasterGatewayChanged(jobMasterGateway);
        globalAggregateManager.notifyJobMasterGatewayChanged(jobMasterGateway);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ReusableTaskComponents that = (ReusableTaskComponents) o;
        return Objects.equals(taskManagerActions, that.taskManagerActions)
                && Objects.equals(checkpointResponder, that.checkpointResponder)
                && Objects.equals(partitionStateChecker, that.partitionStateChecker)
                && Objects.equals(globalAggregateManager, that.globalAggregateManager);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                taskManagerActions,
                checkpointResponder,
                partitionStateChecker,
                globalAggregateManager);
    }

    @Override
    public String toString() {
        return "ReusableTaskComponents{"
                + "taskManagerActions="
                + taskManagerActions
                + ", checkpointResponder="
                + checkpointResponder
                + ", partitionStateChecker="
                + partitionStateChecker
                + ", globalAggregateManager="
                + globalAggregateManager
                + '}';
    }
}
