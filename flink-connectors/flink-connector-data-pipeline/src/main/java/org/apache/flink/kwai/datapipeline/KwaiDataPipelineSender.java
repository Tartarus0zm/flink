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
import org.apache.flink.table.descriptors.DescriptorProperties;
import org.apache.flink.types.Row;

import java.io.Serializable;

/**
 * HTTP and RPC senders must implement <p>KwaiDataPipelineSender</p> to handle data format and failed retries in the send method.
 * If you need field name and field type, you need to overwrite setFieldNames ，setFieldTypes，getFieldNames，getFieldTyoes.
 */
public interface KwaiDataPipelineSender extends Serializable {

	void init(DescriptorProperties descriptorProperties) throws Exception;

	void send(Row data) throws Exception;

	void close();

	default void setFieldNames(String[] fieldNames) {
		// nothing to do
	}

	default String[] getFieldNames() {
		// nothing to do
		return null;
	}

	default void setFieldTypes(TypeInformation<?>[] fieldTypes) {
		// nothing to do
	}

	default TypeInformation<?>[] getFieldTypes() {
		// nothing to do
		return null;
	}

	default void flush() throws Exception {
		//If there are other operational requirements during checkpoint, this method needs to be implemented
	}
}
