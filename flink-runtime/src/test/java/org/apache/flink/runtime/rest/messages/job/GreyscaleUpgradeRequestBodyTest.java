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

package org.apache.flink.runtime.rest.messages.job;

import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.RestRequestMarshallingTestBase;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Tests (un)marshalling of the {@link GreyscaleUpgradeRequestBody}. */
public class GreyscaleUpgradeRequestBodyTest
        extends RestRequestMarshallingTestBase<GreyscaleUpgradeRequestBody> {

    @Override
    protected Class<GreyscaleUpgradeRequestBody> getTestRequestClass() {
        return GreyscaleUpgradeRequestBody.class;
    }

    @Override
    protected GreyscaleUpgradeRequestBody getTestRequestInstance() throws Exception {
        final Map<JobVertexID, List<Integer>> tasks = new HashMap<>();
        tasks.put(new JobVertexID(), Arrays.asList(0, 1));
        tasks.put(new JobVertexID(), Arrays.asList(2, 3));
        return new GreyscaleUpgradeRequestBody(
                tasks, "userJar", Collections.singletonMap("tgz", "http://path/to/a.tgz"), "123");
    }
}
