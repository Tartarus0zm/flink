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

import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.util.FlinkException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.flink.util.Preconditions.checkState;

/** Action to rescale a JobVertex. */
public class JobVertexRescaleAction extends JobVertexUpdateAction {

    private static final Logger log = LoggerFactory.getLogger(JobRescaleAction.class);

    /** The new parallelism to rescale to. */
    private final int newParallelism;

    public JobVertexRescaleAction(JobVertexID jobVertexId, int newParallelism) {
        super(jobVertexId);
        checkState(newParallelism > 0);
        this.newParallelism = newParallelism;
    }

    static boolean rescaleVertex(JobVertex vertex, int newParallelism, boolean forceRescale)
            throws Exception {
        if (vertex.getParallelism() == newParallelism) {
            log.warn(
                    "Skip rescaling job vertex {} because the requested new parallelism {} is equal to the original parallelism.",
                    vertex.getID(),
                    newParallelism);
            return false;
        } else if (!forceRescale && vertex.isParallelismConfigured()) {
            log.warn(
                    "Skip rescaling job vertex {} because its parallelism is explicitly configured to be {}.",
                    vertex.getID(),
                    vertex.getParallelism());
            return false;
        } else if (vertex.getMaxParallelism() != JobVertex.MAX_PARALLELISM_DEFAULT
                && vertex.getMaxParallelism() < newParallelism) {
            String msg =
                    String.format(
                            "Fail to rescaling job vertex %s because the requested new parallelism %s is bigger than the max parallelism %s.",
                            vertex.getID(), newParallelism, vertex.getMaxParallelism());
            log.warn(msg);
            throw new FlinkException(msg);
        } else {
            log.info(
                    "Set jobVertex {} parallelism from {} to {}.",
                    vertex.getID(),
                    vertex.getParallelism(),
                    newParallelism);
            vertex.setParallelism(newParallelism);
            return true;
        }
    }

    @Override
    public boolean updateVertex(JobVertex vertex) throws Exception {
        return rescaleVertex(vertex, newParallelism, true);
    }

    public int getNewParallelism() {
        return newParallelism;
    }

    @Override
    public boolean isJobRestartRequired() {
        return true;
    }

    @Override
    public String toString() {
        return "JobVertexRescaleAction{"
                + "jobVertexId= "
                + getJobVertexId()
                + ", newParallelism="
                + newParallelism
                + '}';
    }
}
