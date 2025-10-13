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

import org.junit.Test;

import java.util.Collections;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/** Tests for {@link JobUpdateActionsStore}. */
public class JobUpdateActionStoreTest {

    @Test
    public void testAddJobUpdateActionAndRemoveOldest() {
        JobUpdateActionsStore store = new JobUpdateActionsStore();
        for (int i = 0; i < JobUpdateActionsStore.JOB_UPDATE_ACTIONS_MAP_CAPACITY + 2; i++) {
            store.add(
                    i,
                    new JobUpdateActionsAndStatus(
                            new JobUpdateActions(
                                    "requestFrom",
                                    "reason",
                                    new JobID(),
                                    Collections.emptyList(),
                                    Collections.emptyList(),
                                    new Configuration()),
                            i));
        }

        assertEquals(
                store.getAllJobUpdateActions().size(),
                JobUpdateActionsStore.JOB_UPDATE_ACTIONS_MAP_CAPACITY);
        for (int i = 2; i < JobUpdateActionsStore.JOB_UPDATE_ACTIONS_MAP_CAPACITY + 2; i++) {
            JobUpdateActionsAndStatus jobUpdateActionsAndStatus = store.get(i);
            assertNotNull(jobUpdateActionsAndStatus);
            assertEquals(
                    jobUpdateActionsAndStatus.getJobUpdateActions(),
                    new JobUpdateActions(
                            "requestFrom",
                            "reason",
                            new JobID(),
                            Collections.emptyList(),
                            Collections.emptyList(),
                            new Configuration()));
            assertEquals(jobUpdateActionsAndStatus.getRequestId(), i);
        }
    }
}
