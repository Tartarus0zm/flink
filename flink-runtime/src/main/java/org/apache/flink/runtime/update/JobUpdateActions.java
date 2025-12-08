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

package org.apache.flink.runtime.update;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.rest.messages.job.update.JobUpdateRequestV2;
import org.apache.flink.runtime.update.action.JobConfigUpdateAction;
import org.apache.flink.runtime.update.action.JobGraphReplaceAction;
import org.apache.flink.runtime.update.action.JobRescaleAction;
import org.apache.flink.runtime.update.action.JobUpdateAction;
import org.apache.flink.runtime.update.action.JobVertexRescaleAction;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * Request containing a list of ordered job update actions. The latter action has higher priorities
 * and can override prior ones if they have conflicts.
 */
public class JobUpdateActions implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String requestFrom;

    private final String reason;

    private final List<JobUpdateAction> updateActions;

    private final Configuration configuration;

    private boolean jobRestartRequired = false;

    @Nullable private List<JobUpdateRequestV2> requests;

    private JobID jobId;

    public JobUpdateActions(
            String requestFrom,
            String reason,
            JobID jobId,
            List<JobUpdateAction> actions,
            List<JobUpdateRequestV2> requests,
            Configuration configuration) {
        this.requestFrom = checkNotNull(requestFrom);
        this.reason = checkNotNull(reason);
        this.jobId = checkNotNull(jobId);
        this.updateActions = checkNotNull(actions);
        this.requests = checkNotNull(requests);
        this.configuration = checkNotNull(configuration);
    }

    public Configuration getConfiguration() {
        return configuration;
    }

    public String getRequestFrom() {
        return requestFrom;
    }

    public String getReason() {
        return reason;
    }

    public List<JobUpdateAction> getUpdateActions() {
        return updateActions;
    }

    @Nullable
    public List<JobUpdateRequestV2> getRequests() {
        return requests;
    }

    public JobID getJobId() {
        return jobId;
    }

    public boolean updateJob(
            JobGraph jobGraph, ClassLoader userClassLoader, JobUpdateAction.Context context)
            throws Exception {
        boolean isUpdated = false;
        for (JobUpdateAction updateAction : updateActions) {
            if (updateAction.updateJobGraph(jobGraph, userClassLoader, context)) {
                isUpdated = true;
                jobRestartRequired |= updateAction.isJobRestartRequired();
            }
        }
        return isUpdated;
    }

    public JobGraph getReplacementJobGraph() {
        List<JobGraphReplaceAction> replaceActions =
                updateActions.stream()
                        .filter(action -> action instanceof JobGraphReplaceAction)
                        .map(action -> (JobGraphReplaceAction) action)
                        .collect(Collectors.toList());
        checkState(replaceActions.size() < 2);
        if (replaceActions.size() == 1) {
            return replaceActions.get(0).getNewJobGraph();
        }
        return null;
    }

    public boolean isJobRestartRequired() {
        return jobRestartRequired;
    }

    public boolean containsJobRescaleAction() {
        return updateActions.stream()
                .anyMatch(
                        action ->
                                action instanceof JobRescaleAction
                                        || action instanceof JobVertexRescaleAction);
    }

    public boolean containsJobConfigUpdateAction() {
        return updateActions.stream().anyMatch(action -> action instanceof JobConfigUpdateAction);
    }

    public boolean containsJobReplaceAction() {
        return updateActions.stream().anyMatch(action -> action instanceof JobGraphReplaceAction);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        JobUpdateActions that = (JobUpdateActions) o;
        return Objects.equals(configuration, that.configuration)
                && jobRestartRequired == that.jobRestartRequired
                && Objects.equals(requestFrom, that.requestFrom)
                && Objects.equals(reason, that.reason)
                && Objects.equals(updateActions, that.updateActions);
    }

    @Override
    public String toString() {
        return "JobUpdateActions{"
                + "requestFrom = '"
                + requestFrom
                + '\''
                + ", reason = '"
                + reason
                + '\''
                + ", configuration = "
                + configuration
                + ", updateActions = "
                + updateActions
                + '}';
    }
}
