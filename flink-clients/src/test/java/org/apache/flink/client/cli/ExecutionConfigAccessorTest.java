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

package org.apache.flink.client.cli;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.TaskManagerOptions;

import org.junit.jupiter.api.Test;

import java.net.URL;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the LIST {@link ExecutionConfigAccessor}. */
class ExecutionConfigAccessorTest {
    @Test
    void testFilterUserJarsFromClasspath() throws Exception {
        final Configuration config = new Configuration();
        final String path0 = "http://path/to/a.jar";
        final String path1 = "http://path/to/b.jar";
        final String path2 = "http://path/to/c.jar";
        config.set(PipelineOptions.CLASSPATHS, Arrays.asList(path0, path1));
        config.set(TaskManagerOptions.HDFS_JARS, Arrays.asList(path2, path0));

        ExecutionConfigAccessor executionConfigAccessor =
                ExecutionConfigAccessor.fromConfiguration(config);

        assertThat(executionConfigAccessor.getClasspaths())
                .containsExactlyInAnyOrder(new URL(path1));
    }

    @Test
    void testFilterUserJarsFromMainJars() throws Exception {
        final Configuration config = new Configuration();
        final String path0 = "http://path/to/a.jar";
        final String path1 = "http://path/to/b.jar";
        final String path2 = "http://path/to/c.jar";
        config.set(PipelineOptions.JARS, Arrays.asList(path0, path1));
        config.set(TaskManagerOptions.HDFS_JARS, Arrays.asList(path2, path0));

        ExecutionConfigAccessor executionConfigAccessor =
                ExecutionConfigAccessor.fromConfiguration(config);

        assertThat(executionConfigAccessor.getJars()).containsExactlyInAnyOrder(new URL(path1));
    }
}
