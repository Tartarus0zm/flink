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

package org.apache.flink.yarn;

import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/** Exit status codes and descriptions for Yarn containers. */
public enum KwaiContainerExitStatus {
    SUCCESS(0, "Container %s exited normally. Diagnostics: %s"),
    INVALID(-1000, "Container %s was invalid. Diagnostics: %s"),
    ABORTED(
            -105,
            "Container %s killed by YARN, either due to being released by the application or being 'lost' due to node failures etc."
                    + " Diagnostics: %s, AM主动回收container导致退出"),
    KILLED_BY_APPMASTER(
            -100,
            "Container %s killed by YARN, either due to being released by the application or being 'lost' due to node failures etc."
                    + " Diagnostics: %s, AM主动回收container导致退出"),
    DISKS_FAILED(
            -101,
            "Container %s is failed because threshold number of the nodemanager-local-directories or"
                    + " threshold number of the nodemanager-log-directories have become bad. Diagnostics: %s, 磁盘损坏导致退出"),
    PREEMPTED(-102, "Container %s was preempted by yarn. Diagnostics: %s, container被抢占导致退出"),
    KILLED_EXCEEDED_VMEM(
            -103,
            "Container %s killed because it needed more virtual memory than the configured limit. Diagnostics: %s, 虚拟内存不足导致退出"),
    KILLED_EXCEEDED_PMEM(
            -104,
            "Container %s killed because it needed more physical memory than the configured limit. Diagnostics: %s, 物理内存不足导致退出"),
    KILLED_BY_RESOURCEMANAGER(
            -106, "Container %s killed by Yarn RM. Diagnostics: %s, RM回收container导致退出"),
    KILLED_AFTER_APP_COMPLETION(
            -107,
            "Container %s killed after the application finished. Diagnostics: %s, App完成后回收container导致退出"),
    KILLED_UNSTABLE_CONTAINER(
            -108, "Container %s killed because it was unstable. Diagnostics: %s, 混部容器资源紧张导致退出"),
    KILLED_EXCEEDED_DISK_CAPACITY_LIMIT(
            -109,
            "Container %s killed because it needed more disk space than the configured limit. Diagnostics: %s, 容器使用磁盘容量超限导致退出"),
    KILLED_EXCEEDED_THREAD_NUM(
            -110,
            "Container %s killed because it needed more threads than the configured limit. Diagnostics: %s, 容器使用线程数超限导致退出"),
    KILLED_EXCEEDED_FD_NUM(
            -111,
            "Container %s killed because it needed more file descriptors than the configured limit. Diagnostics: %s, 容器使用FD文件描述符数超限导致退出"),
    NODE_LOST(
            -112,
            "Container %s killed by yarn because the node it was on was lost. Diagnostics: %s, Yarn主动下线容器所在故障节点导致退出"),
    KILLED_EXCEEDED_LOG_SIZE_LIMIT(
            -113,
            "Container %s killed because it needed more log space than the configured limit. Diagnostics: %s, 容器使用日志容量超限导致退出"),
    KILLED_EXCEEDED_MEM_CAPACITY_LIMIT(
            137,
            "Container %s killed because it needed more memory than the configured limit. Diagnostics: %s, 容器使用内存超限导致退出"),
    KILLED_BY_EXCEPTION(
            143,
            "Container %s killed because of an unknown exception. Diagnostics: %s, 容器被异常Kill退出"),
    UNKNOWN(-1, "Container %s exited. Diagnostics: %s");
    private final int exitCode;
    private final String descriptionFormat;
    private static final Map<Integer, KwaiContainerExitStatus> containerExitStatusMap =
            Arrays.stream(KwaiContainerExitStatus.values())
                    .map(
                            kwaiContainerExitStatus ->
                                    (Map.Entry<Integer, KwaiContainerExitStatus>)
                                            new AbstractMap.SimpleEntry<>(
                                                    kwaiContainerExitStatus.getExitCode(),
                                                    kwaiContainerExitStatus))
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

    KwaiContainerExitStatus(int exitCode, String descriptionFormat) {
        this.exitCode = exitCode;
        this.descriptionFormat = descriptionFormat;
    }

    public int getExitCode() {
        return exitCode;
    }

    public String getDescriptionFormat() {
        return descriptionFormat;
    }

    public static KwaiContainerExitStatus getContainerExitStatusByExitCode(int exitCode) {
        return Optional.ofNullable(containerExitStatusMap.get(exitCode))
                .orElse(KwaiContainerExitStatus.UNKNOWN);
    }
}
