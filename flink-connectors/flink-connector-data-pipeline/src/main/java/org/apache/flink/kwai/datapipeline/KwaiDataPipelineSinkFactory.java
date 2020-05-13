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

package org.apache.flink.kwai.datapipeline;

import org.apache.flink.table.api.TableSchema;
import org.apache.flink.table.descriptors.DescriptorProperties;
import org.apache.flink.table.descriptors.KwaiDataPipelineValidator;
import org.apache.flink.table.factories.StreamTableSinkFactory;
import org.apache.flink.table.sinks.StreamTableSink;
import org.apache.flink.table.utils.TableSchemaUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.flink.table.descriptors.ConnectorDescriptorValidator.CONNECTOR_TYPE;
import static org.apache.flink.table.descriptors.KwaiDataPipelineValidator.CONNECTOR_ADDRESS;
import static org.apache.flink.table.descriptors.KwaiDataPipelineValidator.CONNECTOR_IMPL;
import static org.apache.flink.table.descriptors.KwaiDataPipelineValidator.CONNECTOR_KWAI_EXT;
import static org.apache.flink.table.descriptors.KwaiDataPipelineValidator.CONNECTOR_TIMEOUT;
import static org.apache.flink.table.descriptors.KwaiDataPipelineValidator.CONNECTOR_TYPE_VALUE_DATAPIPELINE;
import static org.apache.flink.table.descriptors.Schema.SCHEMA;
import static org.apache.flink.table.descriptors.Schema.SCHEMA_DATA_TYPE;
import static org.apache.flink.table.descriptors.Schema.SCHEMA_FROM;
import static org.apache.flink.table.descriptors.Schema.SCHEMA_NAME;

/**
 * Factory base for creating configured instances of {@link KwaiDataPipelineTableSink} in a stream environment.
 */
public class KwaiDataPipelineSinkFactory implements StreamTableSinkFactory {

	@Override
	public Map<String, String> requiredContext() {
		Map<String, String> context = new HashMap();
		context.put(CONNECTOR_TYPE, CONNECTOR_TYPE_VALUE_DATAPIPELINE);
		return context;
	}

	@Override
	public List<String> supportedProperties() {
		List<String> properties = new ArrayList<>();
		properties.add(CONNECTOR_ADDRESS);
		properties.add(CONNECTOR_IMPL);
		properties.add(CONNECTOR_TIMEOUT);
		// wildcard
		properties.add(CONNECTOR_KWAI_EXT);

		// schema
		properties.add(SCHEMA + ".#." + SCHEMA_DATA_TYPE);
		properties.add(SCHEMA + ".#." + SCHEMA_NAME);
		properties.add(SCHEMA + ".#." + SCHEMA_FROM);

		return properties;
	}

	@Override
	public StreamTableSink createStreamTableSink(Map properties) {
		DescriptorProperties descriptorProperties = getValidatedProperties(properties);
		TableSchema schema = TableSchemaUtils.getPhysicalSchema(
			descriptorProperties.getTableSchema(SCHEMA));
		return new KwaiDataPipelineTableSink(descriptorProperties, schema);
	}

	private DescriptorProperties getValidatedProperties(Map<String, String> properties) {
		final DescriptorProperties descriptorProperties = new DescriptorProperties(true);
		descriptorProperties.putProperties(properties);
		new KwaiDataPipelineValidator().validate(descriptorProperties);
		return descriptorProperties;
	}
}
