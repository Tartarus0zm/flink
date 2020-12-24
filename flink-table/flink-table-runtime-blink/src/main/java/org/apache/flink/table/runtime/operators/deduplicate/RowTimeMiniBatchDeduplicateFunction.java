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

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.util.BaseRowUtil;
import org.apache.flink.table.runtime.typeutils.BaseRowTypeInfo;
import org.apache.flink.util.Collector;
import org.apache.flink.util.Preconditions;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.apache.flink.table.runtime.operators.deduplicate.DeduplicateFunctionHelper.isDuplicate;
import static org.apache.flink.table.runtime.operators.deduplicate.DeduplicateFunctionHelper.updateDeduplicateResult;

/**
 * This function is used to get the first or last row for every key partition in miniBatch mode.
 */
public class RowTimeMiniBatchDeduplicateFunction
	extends MiniBatchDeduplicateFunctionBase<BaseRow, BaseRow, List<BaseRow>, BaseRow, BaseRow> {

	private static final long serialVersionUID = 1L;

	private final TypeSerializer<BaseRow> serializer;
	private final boolean generateRetraction;
	private final int rowtimeIndex;
	private final boolean keepLastRow;

	public RowTimeMiniBatchDeduplicateFunction(
		BaseRowTypeInfo typeInfo,
		TypeSerializer<BaseRow> serializer,
		long minRetentionTime,
		int rowtimeIndex,
		boolean generateRetraction,
		boolean keepLastRow) {
		super(typeInfo, minRetentionTime);
		this.serializer = serializer;
		this.generateRetraction = generateRetraction;
		this.rowtimeIndex = rowtimeIndex;
		this.keepLastRow = keepLastRow;
	}

	@Override
	public List<BaseRow> addInput(@Nullable List<BaseRow> value, BaseRow input) throws Exception {
		if (value == null) {
			value = new ArrayList<>();
		}
		value.add(serializer.copy(input));
		return value;
	}

	@Override
	public void finishBundle(Map<BaseRow, List<BaseRow>> buffer, Collector<BaseRow> out) throws Exception {
		for (Map.Entry<BaseRow, List<BaseRow>> entry : buffer.entrySet()) {
			BaseRow currentKey = entry.getKey();
			List<BaseRow> bufferedRows = entry.getValue();
			ctx.setCurrentKey(currentKey);
			miniBatchDeduplicateOnRowTime(bufferedRows, out);
		}
	}

	/**
	 * Processes element to deduplicate on keys with row time semantic, sends current element if it is last
	 * or first row, retracts previous element if needed.
	 *
	 * @param bufferedRows          latest row received by deduplicate function
	 * @param out                   underlying collector
	 */
	private void miniBatchDeduplicateOnRowTime(
		List<BaseRow> bufferedRows,
		Collector<BaseRow> out) throws Exception {
		if (bufferedRows.isEmpty()) {
			return;
		}
		BaseRow preRow = state.value();
		//Note: we output all changelog here rather than comparing the first and the last
		// record in buffer then output at most two changelog.
		// The motivation is we need all changelog in versioned table of temporal join.
		for (BaseRow currentRow : bufferedRows) {
			// Check message should be accumulate
			Preconditions.checkArgument(BaseRowUtil.isAccumulateMsg(currentRow));
			if (isDuplicate(preRow, currentRow, rowtimeIndex, keepLastRow)){
				updateDeduplicateResult(
					generateRetraction,
					preRow,
					currentRow,
					out);
				preRow = currentRow;
			}
		}
		state.update(preRow);
	}
}
