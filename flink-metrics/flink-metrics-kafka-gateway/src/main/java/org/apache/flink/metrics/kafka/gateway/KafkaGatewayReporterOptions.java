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

package org.apache.flink.metrics.kafka.gateway;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

/** Config options for {@link KafkaGatewayReporter}. */
public class KafkaGatewayReporterOptions {

    public static final ConfigOption<String> URL =
            ConfigOptions.key("url")
                    .defaultValue("http://kafka-gateway.internal")
                    .withDescription("The KafkaGateway server url.");

    public static final ConfigOption<String> URI =
            ConfigOptions.key("uri")
                    .defaultValue("/forward")
                    .withDescription("The KafkaGateway server uri.");

    public static final ConfigOption<String> CLIENT_IDENTITY =
            ConfigOptions.key("client-identity")
                    .defaultValue("flink-kafka-gateway")
                    .withDescription(
                            "Client identity, used for Kafka gateway server identification data producer.");

    public static final ConfigOption<Integer> INTERVAL_MS =
            ConfigOptions.key("interval-ms")
                    .defaultValue(60000)
                    .withDescription("The time interval for the reporter to report data.");

    public static final ConfigOption<Integer> CONNECT_TIMEOUT_MS =
            ConfigOptions.key("connect-timeout-ms")
                    .defaultValue(5000)
                    .withDescription("Kafka gateway server connection timeout.");

    public static final ConfigOption<Integer> READ_TIMEOUT_MS =
            ConfigOptions.key("read-timeout-ms")
                    .defaultValue(5000)
                    .withDescription("Kafka gateway server read timeout.");

    public static final ConfigOption<String> TOPIC =
            ConfigOptions.key("topic")
                    .noDefaultValue()
                    .withDescription("Specify the topic for data reporting.");
}
