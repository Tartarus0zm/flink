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

import java.util.Map;

import static org.apache.flink.table.runtime.operators.deduplicate.DeduplicateFunctionHelper.isDuplicate;
import static org.apache.flink.table.runtime.operators.deduplicate.DeduplicateFunctionHelper.updateDeduplicateResult;

/**
 * This function is used to get the first or last row for every key partition in miniBatch mode.
 * But only retract once when finish bundle.
 */
public class RowTimeMiniBatchRetractOnceDeduplicateFunction
	extends MiniBatchDeduplicateFunctionBase<BaseRow, BaseRow, BaseRow, BaseRow, BaseRow> {

	private static final long serialVersionUID = 1L;

	private final TypeSerializer<BaseRow> serializer;
	private final boolean generateRetraction;
	private final int rowtimeIndex;
	private final boolean keepLastRow;

	public RowTimeMiniBatchRetractOnceDeduplicateFunction(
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
	public BaseRow addInput(@Nullable BaseRow preRow, BaseRow currentRow) throws Exception {
		// Check message should be accumulate
		Preconditions.checkArgument(BaseRowUtil.isAccumulateMsg(currentRow));
		if (isDuplicate(preRow, currentRow, rowtimeIndex, keepLastRow)) {
			return serializer.copy(currentRow);
		} else {
			return preRow;
		}
	}

	@Override
	public void finishBundle(Map<BaseRow, BaseRow> buffer, Collector<BaseRow> out) throws Exception {
		for (Map.Entry<BaseRow, BaseRow> entry : buffer.entrySet()) {
			BaseRow currentKey = entry.getKey();
			BaseRow bufferedRow = entry.getValue();
			ctx.setCurrentKey(currentKey);
			miniBatchDeduplicateOnRowTime(bufferedRow, out);
		}
	}

	/**
	 * Processes element to deduplicate on keys with row time semantic, sends current element if it is last
	 * or first row, retracts previous element if needed.
	 *
	 * @param bufferedRow           buffered first or last row for this bundle
	 * @param out                   underlying collector
	 */
	private void miniBatchDeduplicateOnRowTime(
		BaseRow bufferedRow,
		Collector<BaseRow> out) throws Exception {
		BaseRow preRow = state.value();
		if (isDuplicate(preRow, bufferedRow, rowtimeIndex, keepLastRow)){
			updateDeduplicateResult(
				generateRetraction,
				preRow,
				bufferedRow,
				out);
			state.update(bufferedRow);
		}
	}
}
