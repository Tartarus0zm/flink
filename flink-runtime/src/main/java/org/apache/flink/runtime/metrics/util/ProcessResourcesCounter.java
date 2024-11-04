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

package org.apache.flink.runtime.metrics.util;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.ConfigConstants;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import oshi.SystemInfo;
import oshi.software.os.OSProcess;
import oshi.software.os.OperatingSystem;

import static org.apache.flink.util.Preconditions.checkState;

/** Daemon thread probing system resources. */
public class ProcessResourcesCounter extends Thread {

    private static final Logger LOG = LoggerFactory.getLogger(ProcessResourcesCounter.class);

    private final OSProcess process;

    private final long probeIntervalMs;

    private long lastUpTime;

    private long lastUserTime;

    private long lastKernelTime;

    private double cpuUsage;

    private double cpuUser;

    private double cpuKernel;

    private long memRss;

    private long memVsz;

    private volatile boolean running = true;

    private final long totalProcessMemory;

    public ProcessResourcesCounter(Time probeInterval) {
        checkState(probeInterval.toMilliseconds() > 0);

        SystemInfo systemInfo = new SystemInfo();
        OperatingSystem operatingSystem = systemInfo.getOperatingSystem();
        this.process = operatingSystem.getProcess(operatingSystem.getProcessId());
        this.probeIntervalMs = probeInterval.toMilliseconds();
        String totalProcessMemoryBytes =
                System.getenv(ConfigConstants.ENV_K8S_TOTAL_PROCESS_MEMORY);
        this.totalProcessMemory =
                totalProcessMemoryBytes == null ? 0 : Long.parseLong(totalProcessMemoryBytes);
    }

    public double getCpuUsage() {
        return cpuUsage;
    }

    public double getCpuUser() {
        return cpuUser;
    }

    public double getCpuKernel() {
        return cpuKernel;
    }

    public long getMemRss() {
        return memRss;
    }

    public long getMemVsz() {
        return memVsz;
    }

    public double getMemRssUsage() {
        return (double) memRss / totalProcessMemory;
    }

    public int getThreadCount() {
        return process.getThreadCount();
    }

    public long getFDCount() {
        return process.getOpenFiles();
    }

    @Override
    public void run() {
        try {
            while (running) {

                long currentUpTime = process.getUpTime();
                long currentUserTime = process.getUserTime();
                long currentKernelTime = process.getKernelTime();

                if (currentUpTime > lastUpTime) {
                    cpuUser =
                            100.0d
                                    * (currentUserTime - lastUserTime)
                                    / (currentUpTime - lastUpTime);
                    cpuKernel =
                            100.0d
                                    * (currentKernelTime - lastKernelTime)
                                    / (currentUpTime - lastUpTime);
                    cpuUsage = cpuUser + cpuKernel;
                }

                lastUpTime = currentUpTime;
                lastUserTime = currentUserTime;
                lastKernelTime = currentKernelTime;

                memRss = process.getResidentSetSize();
                memVsz = process.getVirtualSize();

                Thread.sleep(probeIntervalMs);
            }
        } catch (InterruptedException e) {
            if (running) {
                LOG.warn("{} has failed", ProcessResourcesCounter.class.getSimpleName(), e);
            }
        }
    }

    public void shutdown() throws InterruptedException {
        running = false;
        interrupt();
        join();
    }
}
