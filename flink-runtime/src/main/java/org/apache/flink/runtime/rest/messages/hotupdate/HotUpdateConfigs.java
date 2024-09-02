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

package org.apache.flink.runtime.rest.messages.hotupdate;

import org.apache.flink.runtime.rest.messages.ResponseBody;
import org.apache.flink.util.Preconditions;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Configuration ever hot updated. */
public class HotUpdateConfigs implements ResponseBody {
    public static final String FIELD_NAME_CONFIGS = "configs";

    public static HotUpdateConfigs from(Map<String, Map<String, String>> allConfigs) {
        final List<HotUpdateConfig> result = new ArrayList<>();
        allConfigs.forEach(
                (scopeId, configs) -> {
                    configs.forEach(
                            (key, value) -> {
                                result.add(new HotUpdateConfig(scopeId, key, value));
                            });
                });
        return new HotUpdateConfigs(result);
    }

    @JsonProperty(FIELD_NAME_CONFIGS)
    private final Collection<HotUpdateConfig> configs;

    @JsonCreator
    public HotUpdateConfigs(@JsonProperty(FIELD_NAME_CONFIGS) Collection<HotUpdateConfig> configs) {
        this.configs = Preconditions.checkNotNull(configs);
    }

    @JsonIgnore
    public Collection<HotUpdateConfig> getConfigs() {
        return configs;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        HotUpdateConfigs that = (HotUpdateConfigs) o;
        return Objects.equals(configs, that.configs);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(configs);
    }

    /** Hot update config. */
    public static class HotUpdateConfig {
        public static final String FIELD_NAME_SCOPE_ID = "scopeId";

        public static final String FIELD_NAME_KEY = "key";

        public static final String FIELD_NAME_VALUE = "value";

        @JsonProperty(FIELD_NAME_SCOPE_ID)
        private final String scopeId;

        @JsonProperty(FIELD_NAME_KEY)
        private final String key;

        @JsonProperty(FIELD_NAME_VALUE)
        private final String value;

        public HotUpdateConfig(
                @JsonProperty(FIELD_NAME_SCOPE_ID) String scopeId,
                @JsonProperty(FIELD_NAME_KEY) String key,
                @JsonProperty(FIELD_NAME_VALUE) String value) {
            this.scopeId = Preconditions.checkNotNull(scopeId);
            this.key = Preconditions.checkNotNull(key);
            this.value = Preconditions.checkNotNull(value);
        }

        @JsonIgnore
        public String getKey() {
            return key;
        }

        @JsonIgnore
        public String getValue() {
            return value;
        }

        @JsonIgnore
        public String getScopeId() {
            return scopeId;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            HotUpdateConfig that = (HotUpdateConfig) o;
            return Objects.equals(scopeId, that.scopeId)
                    && Objects.equals(key, that.key)
                    && Objects.equals(value, that.value);
        }

        @Override
        public int hashCode() {
            return Objects.hash(scopeId, key, value);
        }
    }
}
