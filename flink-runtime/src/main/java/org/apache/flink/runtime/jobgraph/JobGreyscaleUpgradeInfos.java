/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.jobgraph;

import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.Preconditions;

import java.io.IOException;
import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Information about the greyscale upgrade. */
public class JobGreyscaleUpgradeInfos implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String DEFAULT_VERSION = "default";

    /**
     * A key for an internal config option (intentionally prefixed with $internal to make this
     * explicit), that we'll serialize the {@link JobGreyscaleUpgradeInfos} into, when writing it to
     * {@link JobGraph}.
     */
    private static final String JOB_GREYSCALE_UPGRADE_INFOS_KEY =
            "$internal.job-greyscale-upgrade-infos";

    private static final JobGreyscaleUpgradeInfos EMPTY =
            new JobGreyscaleUpgradeInfos(Collections.emptyMap());

    private final Map<JobVertexID, Map<Integer, UpgradeInfo>> upgradeInfos;

    public JobGreyscaleUpgradeInfos() {
        this.upgradeInfos = new HashMap<>();
    }

    public JobGreyscaleUpgradeInfos(Map<JobVertexID, Map<Integer, UpgradeInfo>> upgradeInfos) {
        this.upgradeInfos = Preconditions.checkNotNull(upgradeInfos);
    }

    /**
     * Write {@link JobGreyscaleUpgradeInfos greyscale upgrade infos} into the configuration of a
     * given {@link JobGraph}.
     *
     * @param jobGraph job graph to write requirements to
     * @param jobGreyscaleUpgradeInfos greyscale upgrade infos to write
     * @throws IOException in case we're not able to serialize requirements into the configuration
     */
    public static void writeToJobGraph(
            JobGraph jobGraph, JobGreyscaleUpgradeInfos jobGreyscaleUpgradeInfos)
            throws IOException {
        InstantiationUtil.writeObjectToConfig(
                jobGreyscaleUpgradeInfos,
                jobGraph.getJobConfiguration(),
                JOB_GREYSCALE_UPGRADE_INFOS_KEY);
    }

    /**
     * Read {@link JobGreyscaleUpgradeInfos greyscale upgrade infos} from the configuration of a
     * given {@link JobGraph}.
     *
     * @param jobGraph job graph to read requirements from
     * @throws IOException in case we're not able to deserialize requirements from the configuration
     */
    public static Optional<JobGreyscaleUpgradeInfos> readFromJobGraph(JobGraph jobGraph)
            throws IOException {
        try {
            return Optional.ofNullable(
                    InstantiationUtil.readObjectFromConfig(
                            jobGraph.getJobConfiguration(),
                            JOB_GREYSCALE_UPGRADE_INFOS_KEY,
                            JobGreyscaleUpgradeInfos.class.getClassLoader()));
        } catch (ClassNotFoundException e) {
            throw new IOException(
                    "Unable to deserialize JobGreyscaleUpgradeInfos due to missing classes. This might happen when the JobGraph was written from a different Flink version.",
                    e);
        }
    }

    public Map<Integer, UpgradeInfo> getUpgradeInfosOfVertex(JobVertexID jobVertexID) {
        return Optional.ofNullable(upgradeInfos.get(jobVertexID)).orElse(Collections.emptyMap());
    }

    public void updateJobInfos(
            String version,
            Map<JobVertexID, List<Integer>> tasks,
            Map<String, String> configs,
            String userJar) {
        final UpgradeInfo upgradeInfo = new UpgradeInfo(version, configs, userJar);
        tasks.forEach(
                (jobVertexID, indices) -> {
                    for (int index : indices) {
                        upgradeInfos
                                .computeIfAbsent(jobVertexID, id -> new HashMap<>())
                                .put(index, upgradeInfo);
                    }
                });
    }

    public static final class UpgradeInfo implements Serializable {
        private static final long serialVersionUID = 1L;

        private String version;
        private Map<String, String> configs;
        private String userJar;

        public UpgradeInfo(String version, Map<String, String> configs, String userJar) {
            this.version = Preconditions.checkNotNull(version);
            this.configs = Preconditions.checkNotNull(configs);
            this.userJar = Preconditions.checkNotNull(userJar);
        }

        public String getUserJar() {
            return userJar;
        }

        public String getVersion() {
            return version;
        }

        public Map<String, String> getConfigs() {
            return configs;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            final UpgradeInfo that = (UpgradeInfo) o;
            return Objects.equals(version, that.version)
                    && Objects.equals(configs, that.configs)
                    && Objects.equals(userJar, that.userJar);
        }

        @Override
        public int hashCode() {
            return Objects.hash(version, configs, userJar);
        }

        @Override
        public String toString() {
            return "UpgradeInfo{"
                    + "version="
                    + version
                    + ", configs="
                    + configs
                    + ", userJar="
                    + userJar
                    + '}';
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final JobGreyscaleUpgradeInfos that = (JobGreyscaleUpgradeInfos) o;
        return Objects.equals(upgradeInfos, that.upgradeInfos);
    }

    @Override
    public int hashCode() {
        return Objects.hash(upgradeInfos);
    }

    @Override
    public String toString() {
        return "JobGreyscaleUpgradeInfos{" + "upgradeInfos=" + upgradeInfos + '}';
    }
}
