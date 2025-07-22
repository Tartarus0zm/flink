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

package org.apache.flink.yarn.configuration;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.CollectionUtil;

import org.apache.hadoop.yarn.api.ApplicationConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** A class with utilities for setting the log config file. */
@Internal
public class YarnLogConfigUtil {

    private static final Logger LOG = LoggerFactory.getLogger(YarnLogConfigUtil.class);

    public static final String CONFIG_FILE_LOGBACK_NAME = "logback.xml";
    public static final String CONFIG_FILE_LOG4J_NAME = "log4j.properties";

    @VisibleForTesting
    public static Configuration setLogConfigFileInConfig(
            final Configuration configuration, final String configurationDirectory) {

        if (configuration.get(YarnConfigOptionsInternal.APPLICATION_LOG_CONFIG_FILE) != null) {
            return configuration;
        }

        discoverLogConfigFile(configurationDirectory)
                .ifPresent(
                        file ->
                                configuration.set(
                                        YarnConfigOptionsInternal.APPLICATION_LOG_CONFIG_FILE,
                                        file.stream()
                                                .map(File::getPath)
                                                .collect(Collectors.toList())));
        return configuration;
    }

    private static Optional<List<File>> discoverLogConfigFile(final String configurationDirectory) {
        List<File> logConfigFile = new ArrayList<>();

        final File log4jFile =
                new File(configurationDirectory + File.separator + CONFIG_FILE_LOG4J_NAME);
        if (log4jFile.exists()) {
            LOG.info("Found log4j configuration file: {}", log4jFile.getPath());
            logConfigFile.add(log4jFile);
        }

        final File logbackFile =
                new File(configurationDirectory + File.separator + CONFIG_FILE_LOGBACK_NAME);
        if (logbackFile.exists()) {
            LOG.info("Found logback configuration file: {}", logbackFile.getPath());
            logConfigFile.add(logbackFile);
        }
        return Optional.ofNullable(logConfigFile.isEmpty() ? null : logConfigFile);
    }

    public static String getLoggingYarnCommand(final Configuration configuration) {
        checkNotNull(configuration);

        List<String> logConfigFilePath =
                configuration.get(YarnConfigOptionsInternal.APPLICATION_LOG_CONFIG_FILE);
        if (CollectionUtil.isNullOrEmpty(logConfigFilePath)) {
            return "";
        }
        StringBuilder logCommand =
                new StringBuilder(
                        "-Dlog.file=\""
                                + ApplicationConstants.LOG_DIR_EXPANSION_VAR
                                + "/jobmanager.log\"");
        for (String path : logConfigFilePath) {
            final String fileName = new File(path).getName();
            if (fileName.endsWith(CONFIG_FILE_LOG4J_NAME)) {
                logCommand.append(getLog4jCommand(path));
            } else if (fileName.endsWith(CONFIG_FILE_LOGBACK_NAME)) {
                logCommand.append(getLogBackCommand(path));
            } else {
                LOG.warn("Found unknown log configuration file: {}", path);
            }
        }
        return logCommand.toString();
    }

    private static String getLogBackCommand(final String logConfigFilePath) {
        final boolean hasLogback = logConfigFilePath.endsWith(CONFIG_FILE_LOGBACK_NAME);
        if (!hasLogback) {
            return "";
        }

        return " -Dlogback.configurationFile=file:" + CONFIG_FILE_LOGBACK_NAME;
    }

    private static String getLog4jCommand(final String logConfigFilePath) {
        final boolean hasLog4j = logConfigFilePath.endsWith(CONFIG_FILE_LOG4J_NAME);
        if (!hasLog4j) {
            return "";
        }

        return " -Dlog4j.configuration=file:"
                + CONFIG_FILE_LOG4J_NAME
                + " -Dlog4j.configurationFile=file:"
                + CONFIG_FILE_LOG4J_NAME;
    }
}
