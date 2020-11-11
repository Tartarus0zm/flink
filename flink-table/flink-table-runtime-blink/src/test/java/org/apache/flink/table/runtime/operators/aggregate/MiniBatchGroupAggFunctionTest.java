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

import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.runtime.operators.bundle.KeyedMapBundleOperator;
import org.apache.flink.table.runtime.operators.bundle.trigger.CountBundleTrigger;
import org.apache.flink.table.types.logical.RowType;

import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.apache.flink.table.runtime.util.StreamRecordUtils.record;

/**
 * Tests for {@link MiniBatchGroupAggFunction}.
 */
public class MiniBatchGroupAggFunctionTest extends GroupAggFunctionTestBase {

	private OneInputStreamOperatorTestHarness<BaseRow, BaseRow> createTestHarness(
		MiniBatchGroupAggFunction aggFunction) throws Exception {
		CountBundleTrigger<Tuple2<String, String>> trigger = new CountBundleTrigger<>(3);
		KeyedMapBundleOperator operator = new KeyedMapBundleOperator(aggFunction, trigger);

		return new KeyedOneInputStreamOperatorTestHarness<>(operator, rowKeySelector, rowKeySelector.getProducedType());
	}

	private MiniBatchGroupAggFunction createFunction() throws Exception {
		return new MiniBatchGroupAggFunction(
			function,
			generatedEqualiser,
			accTypes,
			RowType.of(inputFieldTypes),
			-1,
			false,
			Time.milliseconds(10).toMilliseconds(),
			true);
	}

	@Test
	public void testMiniBatchGroupAggWithStateTtl() throws Exception {

		MiniBatchGroupAggFunction function = createFunction();
		OneInputStreamOperatorTestHarness<BaseRow, BaseRow> testHarness = createTestHarness(function);
		testHarness.open();
		testHarness.setup();

		testHarness.processElement(record("key1", 1L));
		testHarness.processElement(record("key2", 1L));
		testHarness.processElement(record("key1", 3L));

		testHarness.processElement(record("key1", 2L));
		testHarness.processElement(record("key2", 2L));
		testHarness.processElement(record("key2", 3L));

		//trigger expired state cleanup
		testHarness.setStateTtlProcessingTime(20);
		testHarness.processElement(record("key1", 4L));
		testHarness.processElement(record("key1", 5L));
		testHarness.processElement(record("key1", 6L));

		testHarness.processElement(record("key2", 4L));
		testHarness.processElement(record("key2", 5L));
		testHarness.processElement(record("key2", 6L));

		List<Object> expectedOutput = new ArrayList<>();
		expectedOutput.add(record("key1", 4L));
		expectedOutput.add(record("key2", 1L));
		expectedOutput.add(record("key1", 6L));
		expectedOutput.add(record("key2", 6L));

		expectedOutput.add(record("key1", 15L));
		expectedOutput.add(record("key2", 15L));

		assertor.assertOutputEqualsSorted("output wrong.", expectedOutput, testHarness.getOutput());
		testHarness.close();
	}
}
