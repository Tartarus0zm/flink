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

package org.apache.flink.kwai.datapipeline.example;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.kwai.datapipeline.KwaiDataPipelineSender;
import org.apache.flink.table.descriptors.DescriptorProperties;
import org.apache.flink.types.Row;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.flink.table.descriptors.KwaiDataPipelineValidator.CONNECTOR_ADDRESS;

/**
 * a demo for KwaiDataPipelineSender.
 */
public class KwaiPrintSender implements KwaiDataPipelineSender {

	private static final Logger LOG = LoggerFactory.getLogger(KwaiPrintSender.class);

	private String[] fieldNames;
	private TypeInformation<?>[] fieldTypes;

	public KwaiPrintSender() {
	}

	@Override
	public void init(DescriptorProperties descriptorProperties) throws Exception {
		String address = descriptorProperties.getString(CONNECTOR_ADDRESS);
		LOG.info("KwaiPrintSender address = " + address);
		LOG.info("KwaiPrintSender connector.kwai.aaaaaa = " + descriptorProperties.getString("connector.kwai.aaaaaa"));
	}

	@Override
	public void send(Row data) throws Exception {
		LOG.info("=====================================================");
		for (int i = 0; i < data.getArity(); i++) {
			LOG.info("data[{}][{}][{}] = {} ", i, fieldNames[i], fieldTypes[i], data.getField(i));
		}
	}

	@Override
	public void close() {
		LOG.info("KwaiPrintSender close()");
	}

	@Override
	public void setFieldNames(String[] fieldNames) {
		this.fieldNames = fieldNames;
	}

	@Override
	public String[] getFieldNames() {
		return this.fieldNames;
	}

	@Override
	public void setFieldTypes(TypeInformation<?>[] fieldTypes) {
		this.fieldTypes = fieldTypes;
	}

	@Override
	public TypeInformation<?>[] getFieldTypes() {
		return this.fieldTypes;
	}

	@Override
	public void flush() throws Exception {
		// 在checkpoint时会触发该方法,如果有使用攒一批数据发送一次需求的,可以实现该方法
	}
}
