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
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.Arrays;
import java.util.LinkedList;
import java.util.List;

/**
 * download hdfs file to local dir.
 */
public class HDFSUtils {

	public static final Logger LOG = LoggerFactory.getLogger(HDFSUtils.class);

	public static List<String> downloadHDFSFiles(List<String> dynamicUpgradeFiles, File partentDir, Configuration flinkConfig) {
		List<String> result = new LinkedList<>();
		try {
			org.apache.hadoop.conf.Configuration hadoopConfig = HadoopUtils.getHadoopConfiguration(flinkConfig);
			for (String file : dynamicUpgradeFiles) {
				LOG.warn("prepare download: {}", file);
				Path hdfsFile = new Path(file);
				FileSystem fs = hdfsFile.getFileSystem(hadoopConfig);
				LocalFileSystem localFileSystem = FileSystem.getLocal(hadoopConfig);
				if (fs.exists(hdfsFile)) {
					String fileName = hdfsFile.getName();
					String tmpFileName = fileName + "." + System.currentTimeMillis();
					Path localFile = new Path(partentDir.getAbsolutePath(), fileName);
					Path localTmpFile = new Path(partentDir.getAbsolutePath(), tmpFileName);
					if (localFileSystem.exists(localFile)) {
						LOG.info("{} has exists! skip download!", localFile);
						result.add("hdfs-files/" + fileName);
						continue;
					}
					int retry = 3;
					do {
						retry--;
						if (!localFileSystem.exists(localTmpFile)) {
							break;
						} else {
							LOG.warn("local file {} exists! try again!", localTmpFile);
							localTmpFile = new Path(partentDir.getAbsolutePath(), tmpFileName);
						}
					} while (retry > 0);

					if (retry > 0) {
						long start = System.currentTimeMillis();
						fs.copyToLocalFile(hdfsFile, localTmpFile);
						LOG.info("download hdfs file {}, cost {} ms", hdfsFile, (System.currentTimeMillis() - start));
						if (!localFileSystem.rename(localTmpFile, localFile)) {
							LOG.warn("rename {} to {} failed!", localTmpFile, localFile);
							if (localFileSystem.exists(localFile)) {
								localFileSystem.delete(localTmpFile);
								LOG.warn("local file {} is exists! delete tmp file {}", localFile, localTmpFile);
							} else {
								throw new RuntimeException(localFile + " not exists! but rename failed!");
							}
						}
						result.add("hdfs-files/" + fileName);
					} else {
						throw new RuntimeException("retry 3 times, but local file still exists!");
					}
				} else {
					throw new RuntimeException(file + " not exists!");
				}
			}
		} catch (Exception e) {
			throw new RuntimeException("Kwai upgrade download files fail, " +
				Arrays.toString(dynamicUpgradeFiles.toArray()), e);
		}
		return result;
	}
}
