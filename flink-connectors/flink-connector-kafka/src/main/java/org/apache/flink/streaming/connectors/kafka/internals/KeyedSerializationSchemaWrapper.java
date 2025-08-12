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

package org.apache.flink.streaming.connectors.kafka.internals;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.streaming.util.serialization.KeyedSerializationSchema;

import org.apache.kafka.clients.producer.ProducerRecord;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;

/**
 * A simple wrapper for using the SerializationSchema with the KeyedSerializationSchema interface.
 *
 * @param <T> The type to serialize
 */
@Internal
public class KeyedSerializationSchemaWrapper<T> implements KeyedSerializationSchema<T> {

    private static final long serialVersionUID = 1351665280744549933L;

    private final SerializationSchema<T> serializationSchema;

    public KeyedSerializationSchemaWrapper(SerializationSchema<T> serializationSchema) {
        this.serializationSchema = serializationSchema;
    }

    private transient Method setMarkMethod;

    private transient Method getHeadersMethod;
    private transient Method headersAddMethod;

    @Override
    public byte[] serializeKey(T element) {
        return null;
    }

    @Override
    public byte[] serializeValue(T element) {
        return serializationSchema.serialize(element);
    }

    @Override
    public String getTargetTopic(T element) {
        return null; // we are never overriding the topic
    }

    public ProducerRecord<byte[], byte[]> wrap(ProducerRecord<byte[], byte[]> record, T element) {
        if (serializationSchema instanceof KafkaNewRecordSerializationSchema) {
            return ((KafkaNewRecordSerializationSchema<T>) serializationSchema)
                    .wrap(record, element);
        }

        if (serializationSchema instanceof KafkaTagRecordSerializationSchema) {
            // In the KafkaNewRecordSerializationSchema scenario,
            // a jar conflict occurs when serializing the KafkaNewRecordSerializationSchema
            // because the wrap method has a ProducerRecord in its entry parameter and
            // there is a low version of kafka-client in the hadoop lib.
            // So we introduce a new interface to remove the ProducerRecord dependency to avoid jar
            // conflicts.
            List<String> tags =
                    ((KafkaTagRecordSerializationSchema<T>) serializationSchema).tags(element);
            Map<String, byte[]> headers =
                    ((KafkaTagRecordSerializationSchema<T>) serializationSchema).headers(element);
            try {
                if (setMarkMethod == null) {
                    setMarkMethod = ProducerRecord.class.getDeclaredMethod("mark", List.class);
                    setMarkMethod.setAccessible(true);
                }
                // set kafka tag
                setMarkMethod.invoke(record, tags);

                // set kafka headers
                if (headers != null) {
                    if (getHeadersMethod == null) {
                        getHeadersMethod = ProducerRecord.class.getDeclaredMethod("headers");
                        getHeadersMethod.setAccessible(true);
                    }
                    // get kafka headers object
                    Object kafkaHeaders = getHeadersMethod.invoke(record);
                    if (headersAddMethod == null) {
                        headersAddMethod =
                                kafkaHeaders
                                        .getClass()
                                        .getDeclaredMethod("add", String.class, byte[].class);
                        headersAddMethod.setAccessible(true);
                    }
                    // add data to kafka headers
                    if (headers != null) {
                        for (Map.Entry<String, byte[]> entry : headers.entrySet()) {
                            headersAddMethod.invoke(kafkaHeaders, entry.getKey(), entry.getValue());
                        }
                    }
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        return record;
    }
}
