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

import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.util.BaseRowUtil;
import org.apache.flink.table.runtime.typeutils.BaseRowTypeInfo;
import org.apache.flink.util.Collector;
import org.apache.flink.util.Preconditions;

import static org.apache.flink.table.runtime.operators.deduplicate.DeduplicateFunctionHelper.isDuplicate;
import static org.apache.flink.table.runtime.operators.deduplicate.DeduplicateFunctionHelper.updateDeduplicateResult;

/**
 * This function is used to deduplicate on keys and keeps only first or last row on row time.
 */
public class RowTimeDeduplicateFunction
	extends DeduplicateFunctionBase<BaseRow, BaseRow, BaseRow, BaseRow> {

	private static final long serialVersionUID = 1L;

	private final boolean generateRetraction;
	private final int rowtimeIndex;
	private final boolean keepLastRow;

	public RowTimeDeduplicateFunction(
		BaseRowTypeInfo typeInfo,
		long minRetentionTime,
		int rowtimeIndex,
		boolean generateRetraction,
		boolean keepLastRow) {
		super(typeInfo, null, minRetentionTime);
		this.generateRetraction = generateRetraction;
		this.rowtimeIndex = rowtimeIndex;
		this.keepLastRow = keepLastRow;
	}

	@Override
	public void processElement(BaseRow input, Context ctx, Collector<BaseRow> out) throws Exception {
		deduplicateOnRowTime(input, out);
	}

	/**
	 * Processes element to deduplicate on keys with row time semantic, sends current element if it is last
	 * or first row, retracts previous element if needed.
	 *
	 * @param currentRow            latest row received by deduplicate function
	 * @param out                   underlying collector
	 */
	private void deduplicateOnRowTime(
		BaseRow currentRow,
		Collector<BaseRow> out) throws Exception {
		// Check message should be accumulate
		Preconditions.checkArgument(BaseRowUtil.isAccumulateMsg(currentRow));
		BaseRow preRow = state.value();

		if (isDuplicate(preRow, currentRow, rowtimeIndex, keepLastRow)) {
			updateDeduplicateResult(
				generateRetraction,
				preRow,
				currentRow,
				out);
			state.update(currentRow);
		}
	}
}
