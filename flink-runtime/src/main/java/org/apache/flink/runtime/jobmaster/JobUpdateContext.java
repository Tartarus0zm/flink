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

package org.apache.flink.runtime.jobmaster;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.executiongraph.JobStatusListener;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobmaster.factories.JobManagerJobMetricGroupFactory;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.metrics.groups.JobManagerJobMetricGroup;
import org.apache.flink.runtime.scheduler.SchedulerNG;
import org.apache.flink.runtime.update.TaskManagerReservationInfo;
import org.apache.flink.runtime.util.ResourceCounter;

import java.util.Set;
import java.util.concurrent.CompletableFuture;

/** Context for job hot-update. */
interface JobUpdateContext {

    /**
     * Returns JobManagerJobMetricGroupFactory.
     *
     * @return JobManagerJobMetricGroupFactory
     */
    JobManagerJobMetricGroupFactory getJobManagerJobMetricGroupFactory();

    /**
     * Returns JobManagerJobMetricGroup.
     *
     * @return JobManagerJobMetricGroup
     */
    JobManagerJobMetricGroup getJobManagerJobMetricGroup();

    Configuration getConfiguration();

    /**
     * Returns the main thread executor.
     *
     * @return Main thread executor
     */
    ComponentMainThreadExecutor getMainThreadExecutor();

    /**
     * Create a scheduler which used for an updated job.
     *
     * @param jobGraph the updated graph.
     * @param tracker A tracker for updated job deployed executions
     * @param group A JobManagerJobMetricGroup used for updated job.
     * @param listener A listener monitor the status for updated job.
     * @return a scheduler used for updated job.
     */
    SchedulerNG createScheduler(
            JobGraph jobGraph,
            ExecutionDeploymentTracker tracker,
            JobManagerJobMetricGroup group,
            JobStatusListener listener)
            throws Exception;

    /**
     * Trigger jobMaster to disconnect and release taskManagers because scale down.
     *
     * @param resourceToRelease resourceCounter identifying the resource to release
     * @param taskManagersToReserve the taskManagers that should be reserved
     * @param cause for the release.
     * @return A future which completes when the release action is done.
     */
    CompletableFuture<Acknowledge> disconnectAndReleaseTaskManagers(
            ResourceCounter resourceToRelease,
            Set<ResourceID> taskManagersToReserve,
            Exception cause);

    /**
     * Determines the candidate task managers that are available after releasing resources.
     *
     * @param resourceToRelease A {@link ResourceCounter} object that specifies the resources
     *     intended to be released during the scale-down process.
     * @return A {@link TaskManagerReservationInfo} object containing information about which task
     *     managers are definitely reserved, which are potentially reserved, the count of potential
     *     reserved task managers that are required to become definitively reserved.
     */
    TaskManagerReservationInfo getCandidateAvailableTaskManagerAfterReleaseResources(
            ResourceCounter resourceToRelease);

    /**
     * Being called when a fatal error occurs.
     *
     * @param throwable cause.
     */
    void handleJobMasterError(Throwable throwable);

    /**
     * Update the jobGraph and scheduler in JobMaster.
     *
     * @param jobGraph the updated graph.
     * @param scheduler the updated scheduler.
     * @param group A JobManagerJobMetricGroup used for updated job.
     * @param tracker A tracker for updated job deployed executions.
     * @param listener A listener monitor the status for updated job.
     */
    void updateJobGraphAndScheduler(
            JobGraph jobGraph,
            SchedulerNG scheduler,
            JobManagerJobMetricGroup group,
            ExecutionDeploymentTracker tracker,
            JobMaster.JobManagerJobStatusListener listener);

    /**
     * Update the jobGraph in JobMaster.
     *
     * @param jobGraph the updated graph.
     */
    void updateJobGraph(JobGraph jobGraph);

    /**
     * Create a JobStatusListener which used for an updated job.
     *
     * @return a JobStatusListener used for updated job.
     */
    JobMaster.JobManagerJobStatusListener createNewJobStatusListener();

    /**
     * Returns the user class loader.
     *
     * @return user classLoader
     */
    ClassLoader getUserClassLoader();

    /**
     * Notifies the expected worker count to ResourceManager. Used by JobUpdateManager to inform RM
     * of parallelism changes during hot-update (scale-up detection in preAllocateResources).
     *
     * @param expectedWorkerCount the expected number of workers
     */
    void notifyExpectedWorkerCount(int expectedWorkerCount);
}
