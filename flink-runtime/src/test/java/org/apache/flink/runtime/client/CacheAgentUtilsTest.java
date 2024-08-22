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

package org.apache.flink.runtime.client;

import org.apache.flink.configuration.CacheAgentOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.HttpRequestParams;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Test of {@link CacheAgentUtils} */
class CacheAgentUtilsTest {
    @Test
    void testGetCacheAgentParams() {
        HttpRequestParams cacheAgentParams =
                CacheAgentUtils.getCacheAgentParams(new Configuration());
        assertThat(cacheAgentParams).isNotNull();
        assertThat(cacheAgentParams.getHttpConnTimeout())
                .isEqualTo(CacheAgentOptions.HTTP_CONNECT_TIMEOUT.defaultValue());
        assertThat(cacheAgentParams.getHttpConnTimeout())
                .isEqualTo(CacheAgentOptions.HTTP_CONNECT_TIMEOUT.defaultValue());
        assertThat(cacheAgentParams.getHttpReadTimeout())
                .isEqualTo(CacheAgentOptions.HTTP_READ_TIMEOUT.defaultValue());
        assertThat(cacheAgentParams.getRetryTimes())
                .isEqualTo(CacheAgentOptions.HTTP_RETRY_TIMES.defaultValue());
        assertThat(cacheAgentParams.getRetryWait())
                .isEqualTo(CacheAgentOptions.HTTP_RETRY_WAIT.defaultValue());
        assertThat(cacheAgentParams.getRequestPropertyV())
                .isEqualTo(CacheAgentOptions.HTTP_REQUEST_PROPERTY.defaultValue());
    }
}
