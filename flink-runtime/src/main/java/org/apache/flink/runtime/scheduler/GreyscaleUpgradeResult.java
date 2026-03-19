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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.jobgraph.JobGreyscaleUpgradeInfos;
import org.apache.flink.util.Preconditions;

import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;

/**
 * Result of a greyscale upgrade operation, containing the upgrade infos, the cancel future for task
 * cancellation, and the list of TaskManagers that should be released after cancellation completes.
 */
public class GreyscaleUpgradeResult {

    private final JobGreyscaleUpgradeInfos upgradeInfos;
    private final CompletableFuture<?> cancelFuture;
    private final Collection<ResourceID> taskManagersToRelease;

    public GreyscaleUpgradeResult(
            JobGreyscaleUpgradeInfos upgradeInfos,
            CompletableFuture<?> cancelFuture,
            Collection<ResourceID> taskManagersToRelease) {
        this.upgradeInfos = Preconditions.checkNotNull(upgradeInfos);
        this.taskManagersToRelease =
                taskManagersToRelease != null ? taskManagersToRelease : Collections.emptyList();
        // If there are TaskManagers to release, a cancelFuture must be provided so the caller
        // knows when it is safe to release them.
        Preconditions.checkArgument(
                this.taskManagersToRelease.isEmpty() || cancelFuture != null,
                "cancelFuture must not be null when taskManagersToRelease is non-empty");
        this.cancelFuture = cancelFuture;
    }

    public JobGreyscaleUpgradeInfos getUpgradeInfos() {
        return upgradeInfos;
    }

    public CompletableFuture<?> getCancelFuture() {
        return cancelFuture;
    }

    public Collection<ResourceID> getTaskManagersToRelease() {
        return taskManagersToRelease;
    }
}
