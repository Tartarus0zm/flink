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

import org.apache.flink.runtime.JobExceptionInfo;

import org.apache.flink.shaded.gson.com.google.gson.Gson;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

/** Send job exceptions to kafka. */
public class KafkaJobExceptionSender extends KafkaSender<JobExceptionInfo> {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaJobExceptionSender.class);

    private final Gson gson;

    public KafkaJobExceptionSender(String bootstrapServers, String topic) {
        super(bootstrapServers, topic);
        this.gson = new Gson();
    }

    @Override
    public void send(JobExceptionInfo exceptionInfo) {
        String exceptionInfoStr = gson.toJson(exceptionInfo);
        LOG.info("Send job exception info to kafka: {}.", exceptionInfoStr);
        sendToKafka(gson.toJson(exceptionInfo).getBytes(StandardCharsets.UTF_8));
    }
}
