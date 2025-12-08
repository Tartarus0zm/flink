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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.tasks.CheckpointCoordinatorConfiguration;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

import static org.apache.flink.runtime.jobgraph.tasks.CheckpointCoordinatorConfiguration.MINIMAL_CHECKPOINT_TIME;
import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/** Action to update the job configuration. */
public class JobConfigUpdateAction implements JobUpdateAction {

    private static final Logger log = LoggerFactory.getLogger(JobConfigUpdateAction.class);

    /** The new checkpoint configuration to update to the job. */
    private final Configuration configuration;

    private boolean isUpdated = false;

    // A flag represents whether hot-update should trigger job restart to make update configuration
    // work. This field will be set to true when there is any configuration that needs to be
    // restarted, otherwise it will be false.
    private boolean shouldRestart = false;

    public JobConfigUpdateAction(Map<String, String> config) {
        checkNotNull(config);
        checkState(!config.isEmpty());
        this.configuration = Configuration.fromMap(config);
    }

    @Override
    public boolean updateJobGraph(JobGraph jobGraph, ClassLoader userClassLoader, Context context) {
        configure(jobGraph);
        return isUpdated;
    }

    @Override
    public boolean isJobRestartRequired() {
        return shouldRestart;
    }

    /** Update the jobGraph configuration. */
    private void configure(JobGraph jobGraph) {
        checkNotNull(jobGraph.getCheckpointingSettings());
        configureCheckpointSettings(jobGraph);
    }

    private void configureCheckpointSettings(JobGraph jobGraph) {
        // TODO merge this logic with the original logic in kuaishou
    }

    private void setCheckpointTimeout(JobGraph jobGraph, long timeout) {
        Preconditions.checkArgument(
                timeout >= MINIMAL_CHECKPOINT_TIME,
                "Checkpoint timeout must be larger than or equal to %s ms",
                MINIMAL_CHECKPOINT_TIME);
        CheckpointCoordinatorConfiguration chkConfig =
                jobGraph.getCheckpointingSettings().getCheckpointCoordinatorConfiguration();
        if (chkConfig.getCheckpointTimeout() != timeout) {
            log.info(
                    "Set job {} checkpoint timeout from {} ms to {} ms",
                    jobGraph.getJobID(),
                    chkConfig.getCheckpointTimeout(),
                    timeout);
            chkConfig.setCheckpointTimeout(timeout);
            isUpdated = true;
        }
    }

    public Configuration getConfiguration() {
        return configuration;
    }

    @Override
    public String toString() {
        return "JobConfigUpdateAction{" + "configuration=" + configuration + '}';
    }
}
