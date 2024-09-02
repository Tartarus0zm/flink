/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.connectors.kafka;

import org.apache.flink.util.IOUtils;
import org.apache.flink.util.NetUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.apache.flink.util.Preconditions.checkState;

/** A local kafka server for testing. */
class KafkaTestServer {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaTestServer.class);
    private static final String KAFKA_HOST = "localhost";
    private final int brokerId;
    private final boolean isTransactional;
    private final Properties properties;
    private final File homePath;
    private final File rootPath;
    private int port;
    private Process process;

    KafkaTestServer(int brokerId, boolean isTransactional, Properties properties, File homePath) {
        this.brokerId = brokerId;
        this.isTransactional = isTransactional;
        this.properties = properties;
        this.homePath = homePath;
        this.rootPath =
                new File(
                        System.getProperty("java.io.tmpdir"),
                        "kafka-server-" + brokerId + "-" + UUID.randomUUID());
        this.process = null;
        this.port = -1;
    }

    String getConnectionString() {
        return String.format("%s:%d", KAFKA_HOST, port);
    }

    void start(String zookeeperConnectionString) throws IOException {
        checkState(process == null, "The kafka server is already running.");
        Files.createDirectories(rootPath.toPath());
        port = NetUtils.getAvailablePort().getPort();
        // create the properties file.
        Properties finalProperties = new Properties();
        File defaultPropertiesFile = new File(homePath, "config/server.properties");
        finalProperties.load(Files.newInputStream(defaultPropertiesFile.toPath()));
        if (isTransactional) {
            String listener = String.format("TRANSACTIONAL://%s:%d", KAFKA_HOST, port);
            finalProperties.put("listeners", listener);
            finalProperties.put("advertised.listeners", listener);
            finalProperties.put("listener.security.protocol.map", "TRANSACTIONAL:PLAINTEXT");
            finalProperties.put("inter.broker.listener.name", "TRANSACTIONAL");
            finalProperties.put("log.message.format.version", "0.11.0");
        } else {
            String listener = String.format("PLAINTEXT://%s:%d", KAFKA_HOST, port);
            finalProperties.put("listeners", listener);
            finalProperties.put("advertised.listeners", listener);
        }
        finalProperties.put("broker.id", String.valueOf(brokerId));
        finalProperties.put("log.dirs", rootPath.getAbsolutePath());
        finalProperties.put("auto.create.topics.enable", "true");
        finalProperties.put("default.replication.factor", "1");
        finalProperties.put("offsets.topic.replication.factor", "1");
        finalProperties.put("offsets.topic.num.partitions", "1");
        finalProperties.put("message.max.bytes", String.valueOf(50 * 1024 * 1024));
        finalProperties.put("replica.fetch.max.bytes", String.valueOf(50 * 1024 * 1024));
        finalProperties.put("log.flush.interval.messages", "9223372036854775807");
        finalProperties.put("log.retention.ms", "-1");
        finalProperties.put("group.initial.rebalance.delay.ms", "0");
        finalProperties.put("transaction.state.log.replication.factor", "1");
        finalProperties.put("transaction.state.log.num.partitions", "1");
        finalProperties.put("transaction.state.log.min.isr", "1");
        finalProperties.put("transaction.max.timeout.ms", String.valueOf(2 * 60 * 60 * 1000));
        finalProperties.put("zookeeper.connect", zookeeperConnectionString);
        finalProperties.put("zookeeper.connection.timeout.ms", String.valueOf(30000));
        finalProperties.put("zookeeper.session.timeout.ms", String.valueOf(30000));
        finalProperties.put("test", "true");
        finalProperties.put("log.message.timestamp.type", "CreateTime");
        finalProperties.putAll(properties);
        File finalPropertiesFile = new File(rootPath, "server.properties");
        finalProperties.store(Files.newOutputStream(finalPropertiesFile.toPath()), "");
        // start the kafka server.
        ProcessBuilder processBuilder =
                new ProcessBuilder(
                        "sh", "./kafka-server-start.sh", finalPropertiesFile.getAbsolutePath());
        processBuilder.directory(new File(homePath, "bin"));
        processBuilder.redirectOutput(new File(rootPath, "server.out"));
        processBuilder.redirectError(new File(rootPath, "server.err"));
        Map<String, String> environmentVariables = processBuilder.environment();
        environmentVariables.put("KAFKA_HEAP_OPTS", "-Xmx2G -Xms2G");
        environmentVariables.put("LOG_DIR", rootPath.getAbsolutePath());
        process = processBuilder.start();
        LOG.info(
                "Successfully start the kafka server broker-{}, port: {}, path: {}.",
                brokerId,
                port,
                rootPath);
    }

    void stop() {
        if (process == null) {
            return;
        }
        LOG.info("Stopping the kafka server broker-{}...", brokerId);
        if (process.isAlive()) {
            process.destroy();
            try {
                boolean exited = process.waitFor(1, TimeUnit.MINUTES);
                if (!exited) {
                    LOG.warn(
                            "The kafka server broker-{} does not exit in 1 min, forcibly kill it.",
                            brokerId);
                    process.destroyForcibly();
                }
            } catch (InterruptedException e) {
                process.destroyForcibly();
            }
        }
        try {
            IOUtils.deleteFilesRecursively(rootPath.toPath());
        } catch (Exception e) {
            LOG.warn("Could not properly delete the path {}.", rootPath, e);
        }
        process = null;
    }
}
