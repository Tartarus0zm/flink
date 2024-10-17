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

package org.apache.flink.runtime.state;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.runtime.taskexecutor.TaskExecutionInfo;

import java.util.List;
import java.util.Map;

/**
 * The interface is used for {@link org.apache.flink.api.connector.source.SplitEnumerator} that
 * indicates the split enumerator is recoverable from master failover, the state of enumerator can
 * be updated by current reported states.
 */
@PublicEvolving
public interface RecoverableFromMasterFailover {

    /**
     * Recover enumerator states from reported task execution info.
     *
     * @param serializer a {@link SimpleVersionedSerializer} for splits with status
     * @param taskExecutionInfos taskExecutionInfos fetched on taskManagers
     * @return whether recover successfully from taskExecutionInfos
     */
    boolean recoverFromTaskExecutionInfo(
            SimpleVersionedSerializer<Map<String, SplitsAssignment.SplitAssignmentStatus>>
                    serializer,
            List<TaskExecutionInfo> taskExecutionInfos);
}
