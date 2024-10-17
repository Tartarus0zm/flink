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

import org.apache.flink.runtime.accumulators.AccumulatorSnapshot;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.IOMetrics;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.taskexecutor.slot.SlotOffer;

import java.io.Serializable;
import java.util.Map;
import java.util.Objects;

/**
 * Task execution info to report to JobManager with job recovery enabled after establishing to the
 * new master.
 */
public class TaskExecutionInfo implements Serializable {
    private static final long serialVersionUID = 1L;

    private final ResourceID taskManagerResourceID;
    private final ExecutionState executionState;
    private final long createTimestamp;
    private final ExecutionAttemptID executionAttemptID;
    private final SlotOffer boundSlot;
    private final AccumulatorSnapshot accumulatorSnapshot;
    private final IOMetrics ioMetricsSnapshot;
    private final SlotRequestId slotRequestId;
    private final Map<OperatorID, byte[]> operatorStates;

    public TaskExecutionInfo(
            ResourceID taskManagerResourceID,
            ExecutionState executionState,
            long createTimestamp,
            ExecutionAttemptID executionAttemptID,
            SlotOffer boundSlot,
            AccumulatorSnapshot accumulatorSnapshot,
            IOMetrics ioMetricsSnapshot,
            SlotRequestId slotRequestId,
            Map<OperatorID, byte[]> operatorStates) {
        this.taskManagerResourceID = taskManagerResourceID;
        this.executionState = executionState;
        this.createTimestamp = createTimestamp;
        this.executionAttemptID = executionAttemptID;
        this.boundSlot = boundSlot;
        this.accumulatorSnapshot = accumulatorSnapshot;
        this.ioMetricsSnapshot = ioMetricsSnapshot;
        this.slotRequestId = slotRequestId;
        this.operatorStates = operatorStates;
    }

    public ResourceID getTaskManagerResourceID() {
        return taskManagerResourceID;
    }

    public ExecutionState getExecutionState() {
        return executionState;
    }

    public long getCreateTimestamp() {
        return createTimestamp;
    }

    public ExecutionAttemptID getExecutionAttemptID() {
        return executionAttemptID;
    }

    public SlotOffer getBoundSlot() {
        return boundSlot;
    }

    public AccumulatorSnapshot getAccumulatorSnapshot() {
        return accumulatorSnapshot;
    }

    public IOMetrics getIoMetricsSnapshot() {
        return ioMetricsSnapshot;
    }

    public SlotRequestId getSlotRequestId() {
        return slotRequestId;
    }

    public Map<OperatorID, byte[]> getOperatorStates() {
        return operatorStates;
    }

    @Override
    public String toString() {
        return "TaskExecutionInfo{"
                + "taskManagerResourceID="
                + taskManagerResourceID
                + ", executionState="
                + executionState
                + ", createTimestamp="
                + createTimestamp
                + ", executionAttemptID="
                + executionAttemptID
                + ", boundSlot="
                + boundSlot
                + ", accumulatorSnapshot="
                + accumulatorSnapshot
                + ", ioMetricsSnapshot="
                + ioMetricsSnapshot
                + ", slotRequestId="
                + slotRequestId
                + '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        TaskExecutionInfo that = (TaskExecutionInfo) o;
        return createTimestamp == that.createTimestamp
                && Objects.equals(taskManagerResourceID, that.taskManagerResourceID)
                && executionState == that.executionState
                && Objects.equals(executionAttemptID, that.executionAttemptID)
                && Objects.equals(boundSlot, that.boundSlot)
                && Objects.equals(accumulatorSnapshot, that.accumulatorSnapshot)
                && Objects.equals(ioMetricsSnapshot, that.ioMetricsSnapshot)
                && Objects.equals(slotRequestId, that.slotRequestId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                taskManagerResourceID,
                executionState,
                createTimestamp,
                executionAttemptID,
                boundSlot,
                accumulatorSnapshot,
                ioMetricsSnapshot,
                slotRequestId);
    }
}
