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

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Represents the reservation status of task managers after a resource release operation. It
 * contains detailed information about which task managers are definitely reserved, which are
 * potentially reserved, the count of potential reserved task managers that are required to become
 * definitively reserved.
 */
public class TaskManagerReservationInfo {

    private final Map<ResourceID, Set<AllocationID>> definitivelyReservedTaskManagers;
    private final Map<ResourceID, Set<AllocationID>> potentiallyReservedTaskManagers;
    private final int definitivelyReservedTaskManagerCountInPotential;

    /**
     * Constructs a new {@code TaskManagerReservationInfo} instance with the specified task manager
     * reservation information.
     *
     * @param definitivelyReservedTaskManagers the map of task managers with its slot allocation id
     *     that are definitely reserved after the scale-down.
     * @param potentiallyReservedTaskManagers the map of task managers with its slot allocation id
     *     that might become reserved.
     * @param definitivelyReservedTaskManagerCountInPotential the count of potential reserved task
     *     managers that are required to become definitively reserved.
     */
    public TaskManagerReservationInfo(
            Map<ResourceID, Set<AllocationID>> definitivelyReservedTaskManagers,
            Map<ResourceID, Set<AllocationID>> potentiallyReservedTaskManagers,
            int definitivelyReservedTaskManagerCountInPotential) {
        this.definitivelyReservedTaskManagers = definitivelyReservedTaskManagers;
        this.potentiallyReservedTaskManagers = potentiallyReservedTaskManagers;
        this.definitivelyReservedTaskManagerCountInPotential =
                definitivelyReservedTaskManagerCountInPotential;
    }

    public Map<ResourceID, Set<AllocationID>> getDefinitivelyReservedTaskManagers() {
        return definitivelyReservedTaskManagers;
    }

    public Map<ResourceID, Set<AllocationID>> getPotentiallyReservedTaskManagers() {
        return potentiallyReservedTaskManagers;
    }

    /** Gets the count of task managers that are required to become definitively reserved. */
    public int getDefinitivelyReservedTaskManagerCountInPotential() {
        return definitivelyReservedTaskManagerCountInPotential;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        TaskManagerReservationInfo that = (TaskManagerReservationInfo) o;
        return definitivelyReservedTaskManagerCountInPotential
                        == that.definitivelyReservedTaskManagerCountInPotential
                && Objects.equals(
                        definitivelyReservedTaskManagers, that.definitivelyReservedTaskManagers)
                && Objects.equals(
                        potentiallyReservedTaskManagers, that.potentiallyReservedTaskManagers);
    }
}
