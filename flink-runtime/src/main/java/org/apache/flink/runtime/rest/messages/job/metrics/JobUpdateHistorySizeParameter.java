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

package org.apache.flink.runtime.rest.messages.job.metrics;

import org.apache.flink.runtime.rest.messages.ConversionException;
import org.apache.flink.runtime.rest.messages.MessageQueryParameter;

/** Message query parameter that specifies length of update history pages to be returned. */
public class JobUpdateHistorySizeParameter extends MessageQueryParameter<Integer> {

    private static final String QUERY_PARAMETER_NAME = "size";

    public JobUpdateHistorySizeParameter() {
        super(QUERY_PARAMETER_NAME, MessageParameterRequisiteness.OPTIONAL);
    }

    @Override
    public String getDescription() {
        return "Long value that identifies the length of the update history";
    }

    @Override
    public Integer convertStringToValue(String value) throws ConversionException {
        return Integer.valueOf(value);
    }

    @Override
    public String convertValueToString(Integer value) {
        return String.valueOf(value);
    }
}
