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

package org.apache.flink.runtime.blocklist;

import org.apache.flink.runtime.clusterframework.types.ResourceID;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

/** Test for {@link BlockedTaskManager}. */
public class BlockedTaskManagerTest {

    @Test
    void testEquals() {
        BlockedTaskManager taskManager1 =
                new BlockedTaskManager("node", new ResourceID("tm"), "cause", 1L);
        BlockedTaskManager taskManager2 =
                new BlockedTaskManager("node", new ResourceID("tm"), "cause", 1L);
        BlockedTaskManager taskManager3 =
                new BlockedTaskManager(
                        "node",
                        new ResourceID("tm"),
                        "cause",
                        1L,
                        BlocklistContext.BlockedType.FORBID_ALLOCATE);

        assertThat(taskManager1).isEqualTo(taskManager2);
        assertThat(taskManager1).isEqualTo(taskManager3);
    }

    @Test
    void testNotEquals() {
        BlockedTaskManager blockedTaskManager1 =
                new BlockedTaskManager("node1", new ResourceID("tm1"), "cause1", 1L);
        BlockedTaskManager blockedTaskManager2 =
                new BlockedTaskManager("node2", new ResourceID("tm1"), "cause1", 1L);
        BlockedTaskManager blockedTaskManager3 =
                new BlockedTaskManager("node1", new ResourceID("tm2"), "cause1", 1L);
        BlockedTaskManager blockedTaskManager4 =
                new BlockedTaskManager("node1", new ResourceID("tm1"), "cause2", 1L);
        BlockedTaskManager blockedTaskManager5 =
                new BlockedTaskManager("node1", new ResourceID("tm1"), "cause1", 2L);
        BlockedTaskManager blockedTaskManager6 =
                new BlockedTaskManager(
                        "node1",
                        new ResourceID("tm1"),
                        "cause1",
                        1L,
                        BlocklistContext.BlockedType.PENDING);

        assertThat(blockedTaskManager1).isNotEqualTo(blockedTaskManager2);
        assertThat(blockedTaskManager1).isNotEqualTo(blockedTaskManager3);
        assertThat(blockedTaskManager1).isNotEqualTo(blockedTaskManager4);
        assertThat(blockedTaskManager1).isNotEqualTo(blockedTaskManager5);
        assertThat(blockedTaskManager1).isNotEqualTo(blockedTaskManager6);
    }
}
