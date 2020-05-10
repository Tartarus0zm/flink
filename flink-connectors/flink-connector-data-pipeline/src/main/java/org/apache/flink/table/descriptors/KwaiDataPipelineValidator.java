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

package org.apache.flink.table.descriptors;

import org.apache.flink.annotation.Internal;

/**
 * The validator for Kwai Data Pipeline.
 */
@Internal
public class KwaiDataPipelineValidator extends ConnectorDescriptorValidator {

	public static final String CONNECTOR_TYPE_VALUE_DATAPIPELINE = "data-pipeline";
	public static final String CONNECTOR_ADDRESS = "connector.address";
	public static final String CONNECTOR_IMPL = "connector.impl";
	public static final String CONNECTOR_TIMEOUT = "connector.timeout";
	public static final String CONNECTOR_KWAI_EXT = "connector.kwai.*";

	@Override
	public void validate(DescriptorProperties properties) {
		super.validate(properties);
		validateDataPipelineProperties(properties);
	}

	private void validateDataPipelineProperties(DescriptorProperties properties) {
		properties.validateString(CONNECTOR_ADDRESS, false, 1);
		properties.validateString(CONNECTOR_IMPL, false, 1);
		properties.validateString(CONNECTOR_TIMEOUT, true);
	}
}
