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

package org.apache.flink.core.fs.hadoop;

import org.apache.flink.annotation.Internal;

import java.util.Locale;

/**
 * Strategy for cleaning up Hadoop FileSystem cache when user code ClassLoader is released.
 *
 * <p>This enum defines different strategies to prevent Hadoop FileSystem cache from holding
 * references to closed ClassLoaders, which can cause ClassLoader leaks.
 */
@Internal
public enum HadoopFsCleanupStrategy {

    /**
     * Do not clean up FileSystem cache.
     *
     * <p>This maintains backward compatibility but may cause ClassLoader leaks. Should only be used
     * for debugging or emergency rollback scenarios.
     */
    NONE,

    /**
     * Call FileSystem.closeAll() to clean up all FileSystem instances.
     *
     * <p>This strategy is suitable for single-job TaskManager scenarios where closing all
     * FileSystem connections is acceptable.
     *
     * <p>Advantages:
     *
     * <ul>
     *   <li>Simple and reliable implementation
     *   <li>Complete cleanup of all FileSystem instances
     *   <li>No reflection overhead
     * </ul>
     *
     * <p>Disadvantages:
     *
     * <ul>
     *   <li>Closes all FileSystem instances (affects other tasks in multi-job scenarios)
     * </ul>
     */
    CLOSE_ALL,

    /**
     * Selectively clean up only FileSystem instances using the current ClassLoader.
     *
     * <p>This strategy is suitable for multi-job shared TaskManager scenarios and does not affect
     * FileSystem instances of other jobs.
     *
     * <p>Implementation uses reflection to access {@code FileSystem.Cache} and removes only those
     * entries whose Hadoop {@code Configuration} holds a reference to the ClassLoader being
     * released (or one of its ancestors).
     */
    SELECTIVE;

    private final String alias = name().toLowerCase(Locale.ROOT);

    @Override
    public String toString() {
        return alias;
    }
}
