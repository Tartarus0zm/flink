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

package org.apache.flink.table.runtime.operators.deduplicate;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.runtime.typeutils.BaseRowTypeInfo;
import org.apache.flink.util.Collector;

import static org.apache.flink.table.runtime.operators.deduplicate.DeduplicateFunctionHelper.processLastRowOnProcTime;

/**
 * This function is used to deduplicate on keys and keeps only last row.
 */
public class ProcTimeDeduplicateKeepLastRowFunction
		extends DeduplicateFunctionBase<BaseRow, BaseRow, BaseRow, BaseRow> {

	private static final long serialVersionUID = -291348892087180350L;
	private final boolean generateRetraction;

	public ProcTimeDeduplicateKeepLastRowFunction(
		BaseRowTypeInfo typeInfo,
		long stateRetentionTime,
		boolean generateRetraction) {
		super(typeInfo, null, stateRetentionTime);
		this.generateRetraction = generateRetraction;
	}

	@Override
	public void open(Configuration configure) throws Exception {
		// Only initialize previous state when need generate retraction
		if (generateRetraction) {
			super.open(configure);
		}
	}

	@Override
	public void processElement(BaseRow input, Context ctx, Collector<BaseRow> out) throws Exception {
		processLastRowOnProcTime(input, generateRetraction, state, out);
	}

}
