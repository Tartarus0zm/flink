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

package org.apache.flink.runtime.rest.messages.job.update;

import org.apache.flink.runtime.rest.messages.RequestBody;
import org.apache.flink.runtime.update.JobUpdateRequestType;
import org.apache.flink.util.Preconditions;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;

import java.io.IOException;
import java.io.Serializable;
import java.util.Objects;

/** Base request body for updating job. */
public abstract class JobUpdateRequestV2 implements RequestBody, Serializable {

    public static final String FIELD_NAME_UPDATE_TYPE = "type";
    private static final long serialVersionUID = 1L;

    @JsonProperty(FIELD_NAME_UPDATE_TYPE)
    private final JobUpdateRequestType type;

    @JsonCreator
    public JobUpdateRequestV2(@JsonProperty(FIELD_NAME_UPDATE_TYPE) JobUpdateRequestType type) {
        this.type = Preconditions.checkNotNull(type);
    }

    @JsonIgnore
    public JobUpdateRequestType getType() {
        return type;
    }

    @JsonIgnore
    public abstract void toJson(JsonGenerator jsonGenerator) throws IOException;

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        JobUpdateRequestV2 that = (JobUpdateRequestV2) o;
        return Objects.equals(type, that.type);
    }
}
