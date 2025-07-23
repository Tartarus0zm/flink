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

package org.apache.flink.runtime.util;

import org.apache.flink.configuration.ConfigConstants;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.KwaiOptions;
import org.apache.flink.util.KwaiConstants;
import org.apache.flink.util.StringUtils;

import org.apache.hadoop.fs.FileChecksum;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;

/** The util of hdfs file. */
public class HDFSUtils {
    public static final int CACHE_AGENT_HDFS_CHECK_SUM_SHIFT = 12;
    private static final String HDFS_PORTRAIT_DEFAULT = "Unknown";

    private static final Logger LOG = LoggerFactory.getLogger(HDFSUtils.class);

    public static String getHDFSFileCheckSum(String hdfsUrl, Configuration flinkConfig) {
        try {
            org.apache.hadoop.conf.Configuration hadoopConfig =
                    HadoopUtils.getHadoopConfiguration(flinkConfig);
            Path hdfsFile = new Path(hdfsUrl);
            FileSystem fs = hdfsFile.getFileSystem(hadoopConfig);
            FileChecksum fileChecksum = fs.getFileChecksum(hdfsFile);
            return StringUtils.byteToHexString(
                    fileChecksum.getBytes(),
                    CACHE_AGENT_HDFS_CHECK_SUM_SHIFT,
                    fileChecksum.getLength());
        } catch (Exception e) {
            throw new RuntimeException("Failed to get the checksum of hdfs file " + hdfsUrl, e);
        }
    }

    public static void initHdfsPortraitConfiguration(
            org.apache.hadoop.conf.Configuration conf, Configuration flinkConfiguration) {
        int priority =
                System.getenv(KwaiOptions.KUAISHOU_JOB_PRIORITY.key()) == null
                        ? flinkConfiguration.getInteger(KwaiOptions.KUAISHOU_JOB_PRIORITY)
                        : Integer.parseInt(System.getenv(KwaiOptions.KUAISHOU_JOB_PRIORITY.key()));
        String userName =
                Optional.ofNullable(System.getenv(ConfigConstants.ENV_HADOOP_USER_NAME))
                        .orElse(HDFS_PORTRAIT_DEFAULT);
        String appName =
                Optional.ofNullable(System.getenv(KwaiConstants.ENV_KUAISHOU_APP_NAME))
                        .orElse(HDFS_PORTRAIT_DEFAULT);
        String appId =
                Optional.ofNullable(System.getenv(KwaiConstants.ENV_KUAISHOU_APP_ID))
                        .orElse(HDFS_PORTRAIT_DEFAULT);
        String sourceType = flinkConfiguration.get(KwaiOptions.KUAISHOU_HDFS_SOURCE_TYPE);
        String jobType = flinkConfiguration.getString(KwaiOptions.KUAISHOU_JOB_TYPE);

        LOG.info(
                "InitHdfsPortrait priority:{},userName:{},appName:{},appId:{},sourceType:{},jobType:{}",
                priority,
                userName,
                appName,
                appId,
                sourceType,
                jobType);

        conf.setInt(KwaiOptions.KUAISHOU_HDFS_PRIORITY.key(), priority);
        conf.setInt(KwaiOptions.KUAISHOU_JOB_PRIORITY.key(), priority);
        conf.set(KwaiOptions.KUAISHOU_HDFS_CONF_TENANT.key(), userName);
        conf.set(KwaiOptions.KUAISHOU_HDFS_CONF_DAGID.key(), appName);
        conf.set(KwaiOptions.KUAISHOU_HDFS_CONF_APPID.key(), appId);
        conf.set(KwaiOptions.KUAISHOU_HDFS_SOURCE_TYPE.key(), sourceType);
        conf.set(KwaiOptions.KUAISHOU_HDFS_TAG.key(), jobType);
    }
}
