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

package org.apache.flink.util;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the {@link KwaiJsonUtils}. */
public class KwaiJsonUtilsTest {

    private static final String SUCCESS_JSON_DATA_PARAM = "{\"code\":0, \"data\":\"zm\"}";
    private static final String FAILED_JSON_DATA_PARAM =
            "{\"code\": 1, \"message\":\"server error\"}";
    private static final String SUCCESS_JSON_DATA_SUB_PARAM =
            "{\"code\":0, \"data\":{\"test_key\": \"zm\"}}";

    @Test
    public void testParseJsonAndGetData() {
        assertThat(KwaiJsonUtils.parseJsonAndGetData(SUCCESS_JSON_DATA_PARAM)).isEqualTo("zm");
        assertThat(KwaiJsonUtils.parseJsonAndGetData(FAILED_JSON_DATA_PARAM)).isEqualTo(null);
    }

    @Test
    public void testGetValueByKeyFromDataParam() {
        assertThat(
                        KwaiJsonUtils.getValueByKeyFromDataParam(
                                SUCCESS_JSON_DATA_SUB_PARAM, "test_key"))
                .isEqualTo("zm");
        assertThat(
                        KwaiJsonUtils.getValueByKeyFromDataParam(
                                SUCCESS_JSON_DATA_SUB_PARAM, "test_key1"))
                .isEqualTo(null);
    }
}
