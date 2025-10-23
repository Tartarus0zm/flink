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

package org.apache.flink.runtime.jobgraph;

import org.apache.flink.configuration.Configuration;

import java.io.IOException;
import java.io.Serializable;

/** Interface for updating the partitioner of a job edge. */
public interface JobEdgePartitionerUpdater extends Serializable {

    /**
     * Updates the partitioner for the specified job vertex. This method modifies only those
     * partitioner that are auto-generated.
     *
     * @param jobVertex the job vertex whose partitioner needs to be updated
     * @param configuration the configuration used for the update
     * @param userCodeClassLoader the class loader for user code
     * @throws IOException if an I/O error occurs during the update
     */
    void updateOutputPartitioner(
            JobVertex jobVertex, Configuration configuration, ClassLoader userCodeClassLoader)
            throws IOException;
}
