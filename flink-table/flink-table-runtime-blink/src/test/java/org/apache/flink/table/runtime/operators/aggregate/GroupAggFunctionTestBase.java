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

package org.apache.flink.table.runtime.operators.aggregate;

import org.apache.flink.table.runtime.generated.AggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedAggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.over.SumAggsHandleFunction;
import org.apache.flink.table.runtime.typeutils.BaseRowTypeInfo;
import org.apache.flink.table.runtime.util.BaseRowHarnessAssertor;
import org.apache.flink.table.runtime.util.BaseRowRecordEqualiser;
import org.apache.flink.table.runtime.util.BinaryRowKeySelector;
import org.apache.flink.table.runtime.util.GenericRowRecordSortComparator;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.VarCharType;

/**
 * Base class of tests for all kinds of GroupAgg.
 */
abstract class GroupAggFunctionTestBase {
	LogicalType[] inputFieldTypes = new LogicalType[] {
		new VarCharType(VarCharType.MAX_LENGTH),
		new BigIntType()
	};

	BaseRowTypeInfo inputRowType = new BaseRowTypeInfo(new VarCharType(VarCharType.MAX_LENGTH), new BigIntType());

	BinaryRowKeySelector rowKeySelector = new BinaryRowKeySelector(new int[] { 0 }, inputFieldTypes);

	LogicalType[] accTypes = new LogicalType[] { new BigIntType() };

	GeneratedAggsHandleFunction function =
		new GeneratedAggsHandleFunction("Function", "", new Object[0]) {
			@Override
			public AggsHandleFunction newInstance(ClassLoader classLoader) {
				return new SumAggsHandleFunction(1);
			}
	};

	static GeneratedRecordEqualiser generatedEqualiser =
		new GeneratedRecordEqualiser("", "", new Object[0]) {

		private static final long serialVersionUID = 8932460173848746733L;

		@Override
		public RecordEqualiser newInstance(ClassLoader classLoader) {
			return new BaseRowRecordEqualiser();
		}
	};

	BaseRowHarnessAssertor assertor = new BaseRowHarnessAssertor(
		inputRowType.getFieldTypes(),
		new GenericRowRecordSortComparator(0, inputFieldTypes[0]));
}
