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

package org.apache.flink.runtime.rest.handler.hotupdate;

import org.apache.flink.configuration.ConfigConstants;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphBuilder;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link HotUpdateUtils}. */
class HotUpdateUtilsTest {
    @Test
    void testWriteToJobGraph() throws Exception {
        final String key = HotUpdateType.ENABLE_CHECKPOINT.getName();
        final String value = "false";

        final JobGraph jobGraph = JobGraphBuilder.newStreamingJobGraphBuilder().build();

        HotUpdateUtils.writeToJobGraph(jobGraph, Collections.singletonMap(key, value));

        final Optional<Map<String, String>> recover = HotUpdateUtils.readFromJobGraph(jobGraph);
        assertThat(recover).isPresent();
        assertThat(recover.get()).containsKey(key);
        assertThat(recover.get().get(key)).isEqualTo(value);
    }

    @Test
    void testShouldPersist() {
        final String key1 = HotUpdateType.ENABLE_CHECKPOINT.getName();
        final String key2 = HotUpdateType.PARALLELISM.getName();
        final String key3 = ConfigConstants.DEFAULT_DYNAMIC_CONF_PREFIX + "abc";
        final String key4 = "abc";

        assertThat(HotUpdateUtils.shouldPersist(key1)).isTrue();
        assertThat(HotUpdateUtils.shouldPersist(key2)).isTrue();
        assertThat(HotUpdateUtils.shouldPersist(key3)).isTrue();
        assertThat(HotUpdateUtils.shouldPersist(key4)).isFalse();
    }

    @Test
    void testIsUserConfig() {
        final String key1 = HotUpdateType.ENABLE_CHECKPOINT.getName();
        final String key2 = ConfigConstants.DEFAULT_DYNAMIC_CONF_PREFIX + "abc";
        final String key3 = "abc";
        assertThat(HotUpdateUtils.isUserConfig(key1)).isFalse();
        assertThat(HotUpdateUtils.isUserConfig(key2)).isTrue();
        assertThat(HotUpdateUtils.isUserConfig(key3)).isFalse();
    }

    @Test
    void testSourceCoordinatorAware() {
        final String key1 = HotUpdateType.MAX_SOURCE_WATERMARK_DIFF.getName();
        final String key2 = ConfigConstants.DEFAULT_DYNAMIC_CONF_PREFIX + "abc";
        final String key3 = HotUpdateType.JOB_SOURCE_LIMIT_QPS.getName();
        assertThat(HotUpdateType.sourceCoordinatorAware(key1)).isTrue();
        assertThat(HotUpdateType.sourceCoordinatorAware(key2)).isFalse();
        assertThat(HotUpdateType.sourceCoordinatorAware(key3)).isFalse();
    }

    @Test
    void testSourceOperatorAware() {
        final String key1 = HotUpdateType.MAX_SOURCE_WATERMARK_DIFF.getName();
        final String key2 = ConfigConstants.DEFAULT_DYNAMIC_CONF_PREFIX + "abc";
        final String key3 = HotUpdateType.JOB_SOURCE_LIMIT_QPS.getName();
        assertThat(HotUpdateType.sourceOperatorAware(key1)).isTrue();
        assertThat(HotUpdateType.sourceOperatorAware(key2)).isFalse();
        assertThat(HotUpdateType.sourceOperatorAware(key3)).isTrue();
    }
}
