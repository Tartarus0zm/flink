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

package org.apache.flink.connector.kafka.source;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Test for {@link KafkaPropertiesUtil}. */
public class KafkaPropertiesUtilTest {

    private static final String CLUSTER_ID = "test-cluster-123";
    private static final String USER_PREFIX = "user-prefix";
    private static final String FULL_PREFIX = USER_PREFIX + "-" + CLUSTER_ID;
    private final Properties properties = new Properties();
    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeEach
    public void setup() {
        // Configure mapper to match production settings
        mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        properties.clear();
        properties.setProperty(KafkaSourceOptions.CLIENT_ID_PREFIX.key(), USER_PREFIX);
    }

    @Test
    public void testCopyProperties() {
        Properties source = new Properties();
        source.setProperty("key1", "value1");
        source.setProperty("key2", "value2");

        Properties target = new Properties();
        KafkaPropertiesUtil.copyProperties(source, target);

        assertEquals("value1", target.getProperty("key1"));
        assertEquals("value2", target.getProperty("key2"));
    }

    @Test
    public void testClientIdPrefixSetting() {
        KafkaPropertiesUtil.setClientIdPrefix(properties, CLUSTER_ID);
        assertEquals(
                FULL_PREFIX, properties.getProperty(KafkaSourceOptions.CLIENT_ID_PREFIX.key()));
    }

    @Test
    public void testClientIdPrefixSetting_WhenNoPrefixExists() {
        Properties props = new Properties();
        KafkaPropertiesUtil.setClientIdPrefix(props, CLUSTER_ID);
        assertEquals(
                "null-" + CLUSTER_ID, props.getProperty(KafkaSourceOptions.CLIENT_ID_PREFIX.key()));
    }

    @Test
    public void testListPropertiesToJson() throws IOException {
        List<Properties> propsList = new ArrayList<>();
        propsList.add(new Properties());
        propsList.add(new Properties());
        propsList.get(0).setProperty("key", "value");
        propsList.get(1).setProperty("name", "test");

        String json = KafkaPropertiesUtil.listPropertiesToJson(propsList);
        List<Map<String, String>> result =
                mapper.readValue(json, new TypeReference<List<Map<String, String>>>() {});

        assertEquals(2, result.size());
        assertEquals("value", result.get(0).get("key"));
        assertEquals("test", result.get(1).get("name"));
    }

    @Test
    public void testListPropertiesToJson_EmptyList() throws IOException {
        String result = KafkaPropertiesUtil.listPropertiesToJson(new ArrayList<>());
        assertEquals("", result);
    }

    @Test
    public void testJsonToListProperties() throws IOException {
        String json = "[{\"key\":\"value\"},{\"name\":\"test\"}]";
        List<Properties> result = KafkaPropertiesUtil.jsonToListProperties(json);

        assertEquals(2, result.size());
        assertEquals("value", result.get(0).getProperty("key"));
        assertEquals("test", result.get(1).getProperty("name"));
    }

    @Test
    public void testJsonToListProperties_EmptyJson() throws IOException {
        List<Properties> result = KafkaPropertiesUtil.jsonToListProperties("");
        assertEquals(0, result.size());
    }

    @Test
    public void testJsonToListProperties_NullInput() throws IOException {
        List<Properties> result = KafkaPropertiesUtil.jsonToListProperties(null);
        assertEquals(0, result.size());
    }

    @Test
    public void testJsonToListProperties_WhitespaceOnly() throws IOException {
        List<Properties> result = KafkaPropertiesUtil.jsonToListProperties("   ");
        assertEquals(0, result.size());
    }
}
