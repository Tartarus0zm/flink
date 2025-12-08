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

package org.apache.flink.runtime.update.action;

import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** Action to update a JobVertex. */
public abstract class JobVertexUpdateAction implements JobUpdateAction {

    /** The job vertex ID. */
    private final JobVertexID jobVertexId;

    public JobVertexUpdateAction(JobVertexID jobVertexId) {
        this.jobVertexId = checkNotNull(jobVertexId);
    }

    public abstract boolean updateVertex(JobVertex jobVertex) throws Exception;

    @Override
    public boolean updateJobGraph(JobGraph jobGraph, ClassLoader userClassLoader, Context context)
            throws Exception {
        JobVertex vertex = jobGraph.findVertexByID(jobVertexId);
        if (vertex == null) {
            String msg = String.format("Unknown JobVertexID: %s", jobVertexId);
            throw new IllegalArgumentException(msg);
        } else {
            return updateVertex(vertex);
        }
    }

    public JobVertexID getJobVertexId() {
        return jobVertexId;
    }
}
