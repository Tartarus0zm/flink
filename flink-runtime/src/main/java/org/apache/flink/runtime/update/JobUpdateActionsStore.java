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

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.Map;

/** A job update store which stores update action history. */
public class JobUpdateActionsStore {

    public static final int JOB_UPDATE_ACTIONS_MAP_CAPACITY = 100;

    public void add(Integer requestId, JobUpdateActionsAndStatus actionsAndStatus) {
        store.put(requestId, actionsAndStatus);
    }

    public JobUpdateActionsAndStatus get(Integer requestId) {
        return store.get(requestId);
    }

    private final Map<Integer, JobUpdateActionsAndStatus> store =
            new LinkedHashMap<Integer, JobUpdateActionsAndStatus>() {
                @Override
                protected boolean removeEldestEntry(Map.Entry eldest) {
                    return store.size() > JOB_UPDATE_ACTIONS_MAP_CAPACITY;
                }
            };

    public Collection<JobUpdateActionsAndStatus> getAllJobUpdateActions() {
        return new LinkedList<>(store.values());
    }
}
