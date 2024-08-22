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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.StringUtils;

import org.apache.hadoop.fs.FileChecksum;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

/** The util of hdfs file. */
public class HDFSUtils {
    public static final int CACHE_AGENT_HDFS_CHECK_SUM_SHIFT = 12;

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
}
