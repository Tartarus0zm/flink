/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.flink.runtime.jobgraph.tasks;

import org.apache.flink.annotation.Internal;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.SerializedValue;

import java.util.Collections;
import java.util.Map;

/**
 * An task that is coordinated, i.e. contains operators coordinated by {@link OperatorCoordinator}.
 */
@Internal
public interface CoordinatedTask {
    /** Dispatch the given event to the specific operator. */
    void dispatchOperatorEvent(OperatorID operator, SerializedValue<OperatorEvent> event)
            throws FlinkException;

    /** Dispatch the given event to the all operators. */
    void dispatchOperatorEvent(SerializedValue<OperatorEvent> event) throws FlinkException;

    /**
     * Get coordinated states of all operators on this task.
     *
     * @return serialized operator splits and {@link
     *     org.apache.flink.api.connector.source.SplitsAssignment.SplitAssignmentStatus} mapped by
     *     {@link OperatorID}
     */
    default Map<OperatorID, byte[]> getCoordinatedOperatorsStates() {
        return Collections.emptyMap();
    }
}
