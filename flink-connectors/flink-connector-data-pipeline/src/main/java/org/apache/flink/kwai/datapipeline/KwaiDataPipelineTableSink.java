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

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.descriptors.DescriptorProperties;
import org.apache.flink.table.sinks.AppendStreamTableSink;
import org.apache.flink.table.utils.TableConnectorUtils;
import org.apache.flink.table.utils.TableSchemaUtils;
import org.apache.flink.types.Row;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;

import static org.apache.flink.table.descriptors.KwaiDataPipelineValidator.CONNECTOR_IMPL;

/**
 * A simple sink to emit data to external system.
 */
public class KwaiDataPipelineTableSink implements AppendStreamTableSink<Row> {

	private static final Logger LOG = LoggerFactory.getLogger(KwaiDataPipelineTableSink.class);

	private DescriptorProperties descriptorProperties;
	/** The schema of the table. */
	private final TableSchema schema;

	public KwaiDataPipelineTableSink(DescriptorProperties descriptorProperties, TableSchema schema) {
		this.descriptorProperties = descriptorProperties;
		this.schema = TableSchemaUtils.checkNoGeneratedColumns(schema);
	}

	@Override
	public void emitDataStream(DataStream<Row> dataStream) {
		consumeDataStream(dataStream);
	}

	@Override
	public DataStreamSink<?> consumeDataStream(DataStream<Row> dataStream) {
		try {
			Class dataPipelineClass = descriptorProperties.getClass(CONNECTOR_IMPL, KwaiDataPipelineSender.class);
			LOG.info("Kwai Flink: init {} for kwai data-pipeline", dataPipelineClass.getCanonicalName());
			KwaiDataPipelineSender sender = (KwaiDataPipelineSender) dataPipelineClass.newInstance();
			sender.init(descriptorProperties);
			sender.setFieldNames(getFieldNames());
			sender.setFieldTypes(getFieldTypes());
			KwaiDataPipelineSinkFunction dataPipelineSinkFunction = new KwaiDataPipelineSinkFunction(sender);
			return dataStream
				.addSink(dataPipelineSinkFunction)
				.setParallelism(dataStream.getParallelism())
				.name(TableConnectorUtils.generateRuntimeName(this.getClass(), getFieldNames()));
		} catch (Exception e) {
			throw new TableException("initialize Kwai data-pipeline failed!", e);
		}
	}

	@Override
	public KwaiDataPipelineTableSink configure(String[] fieldNames, TypeInformation<?>[] fieldTypes) {
		if (!Arrays.equals(getFieldNames(), fieldNames) || !Arrays.equals(getFieldTypes(), fieldTypes)) {
			throw new ValidationException("Reconfiguration with different fields is not allowed. " +
				"Expected: " + Arrays.toString(getFieldNames()) + " / " + Arrays.toString(getFieldTypes()) + ". " +
				"But was: " + Arrays.toString(fieldNames) + " / " + Arrays.toString(fieldTypes));
		}
		return this;
	}

	@Override
	public TypeInformation<Row> getOutputType() {
		return schema.toRowType();
	}

	@Override
	public String[] getFieldNames() {
		return schema.getFieldNames();
	}

	@Override
	public TypeInformation<?>[] getFieldTypes() {
		return schema.getFieldTypes();
	}
}
