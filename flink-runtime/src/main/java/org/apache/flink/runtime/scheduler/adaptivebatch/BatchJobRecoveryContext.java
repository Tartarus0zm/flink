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

package org.apache.flink.runtime.scheduler.adaptivebatch;

import org.apache.flink.runtime.JobException;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.JobVertexInputInfo;
import org.apache.flink.runtime.executiongraph.ResultPartitionBytes;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.jobgraph.IntermediateResultPartitionID;
import org.apache.flink.runtime.scheduler.JobRecoveryContext;

import java.util.List;
import java.util.Map;

/** Context for batch job recovery. */
public interface BatchJobRecoveryContext extends JobRecoveryContext {

    /**
     * Initializes a given job vertex with the specified parallelism and input information.
     *
     * @param jobVertex The job vertex to initialize.
     * @param parallelism The parallelism to set for the job vertex.
     * @param jobVertexInputInfos The input information for the job vertex.
     * @param createTimestamp The timestamp marking the creation of the job vertex.
     */
    void initializeJobVertex(
            ExecutionJobVertex jobVertex,
            int parallelism,
            Map<IntermediateDataSetID, JobVertexInputInfo> jobVertexInputInfos,
            long createTimestamp)
            throws JobException;

    /**
     * Updates the metrics related to the result partition sizes.
     *
     * @param resultPartitionBytes Mapping of partition IDs to their respective result partition
     *     bytes.
     */
    void updateResultPartitionBytesMetrics(
            Map<IntermediateResultPartitionID, ResultPartitionBytes> resultPartitionBytes);

    /**
     * Updates the job topology with new job vertices that were initialized.
     *
     * @param newlyInitializedJobVertices List of job vertices that have been initialized.
     */
    void updateTopology(List<ExecutionJobVertex> newlyInitializedJobVertices);
}
