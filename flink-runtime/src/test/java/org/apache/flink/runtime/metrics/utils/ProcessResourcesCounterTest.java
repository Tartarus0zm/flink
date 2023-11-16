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

package org.apache.flink.runtime.metrics.utils;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.metrics.util.ProcessResourcesCounter;

import org.junit.Test;

import static org.junit.Assert.assertTrue;

/** Unit tests for {@link ProcessResourcesCounter}. */
public class ProcessResourcesCounterTest {

    @Test
    public void testUpdateProcessResources() throws InterruptedException {
        ProcessResourcesCounter processResources =
                new ProcessResourcesCounter(Time.milliseconds(500));

        double initialCpuUsage = processResources.getCpuUsage();
        double cpuUsage;

        processResources.start();
        // wait for stats to update/calculate
        try {
            do {
                Thread.sleep(1);
                cpuUsage = processResources.getCpuUsage();
            } while (processResources.isAlive()
                    && (initialCpuUsage == cpuUsage || Double.isNaN(cpuUsage) || cpuUsage == 0.0));
        } finally {
            processResources.shutdown();
            processResources.join();
        }

        assertTrue(cpuUsage > 0);
    }
}
