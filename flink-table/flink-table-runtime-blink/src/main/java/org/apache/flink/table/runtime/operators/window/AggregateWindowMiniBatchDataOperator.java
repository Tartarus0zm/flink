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

package org.apache.flink.table.runtime.operators.window;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.util.BaseRowUtil;
import org.apache.flink.table.runtime.generated.GeneratedNamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.NamespaceAggsHandleFunction;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.operators.bundle.trigger.BundleTrigger;
import org.apache.flink.table.runtime.operators.window.assigners.WindowAssigner;
import org.apache.flink.table.runtime.operators.window.triggers.Trigger;
import org.apache.flink.table.runtime.typeutils.BaseRowSerializer;
import org.apache.flink.table.types.logical.LogicalType;

import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;

/**
 * A {@link AggregateWindowMiniBatchDataOperator} for grouped window aggregates with Mini-batch.
 *
 * <p>Window mini-batch with copy original input data.
 */
public class AggregateWindowMiniBatchDataOperator<K, W extends Window> extends AggregateWindowMiniBatchOperator<K, W> {

	private static final long serialVersionUID = 1L;

	/** mini-batch cache for window agg. */
	private transient Map<W, Map<K, List<BaseRow>>> dataBuffer;

	/** For serializing the input row. */
	private transient TypeSerializer<BaseRow> inputRowSerializer;

	AggregateWindowMiniBatchDataOperator(
			NamespaceAggsHandleFunction<W> windowAggregator,
			RecordEqualiser equaliser,
			WindowAssigner<W> windowAssigner,
			Trigger<W> trigger,
			TypeSerializer<W> windowSerializer,
			LogicalType[] inputFieldTypes,
			LogicalType[] accumulatorTypes,
			LogicalType[] aggResultTypes,
			LogicalType[] windowPropertyTypes,
			int rowtimeIndex,
			boolean sendRetraction,
			long allowedLateness,
			boolean enableSkipSameUBUA,
			BundleTrigger countBundleTrigger) {
		super(windowAggregator,
			equaliser,
			windowAssigner,
			trigger,
			windowSerializer,
			inputFieldTypes,
			accumulatorTypes,
			aggResultTypes,
			windowPropertyTypes,
			rowtimeIndex,
			sendRetraction,
			allowedLateness,
			enableSkipSameUBUA,
			countBundleTrigger);
	}

	AggregateWindowMiniBatchDataOperator(
			GeneratedNamespaceAggsHandleFunction<W> generatedAggWindowAggregator,
			GeneratedRecordEqualiser generatedEqualiser,
			WindowAssigner<W> windowAssigner,
			Trigger<W> trigger,
			TypeSerializer<W> windowSerializer,
			LogicalType[] inputFieldTypes,
			LogicalType[] accumulatorTypes,
			LogicalType[] aggResultTypes,
			LogicalType[] windowPropertyTypes,
			int rowtimeIndex,
			boolean sendRetraction,
			long allowedLateness,
			boolean enableSkipSameUBUA,
			BundleTrigger countBundleTrigger) {
		super(generatedAggWindowAggregator,
			generatedEqualiser,
			windowAssigner,
			trigger,
			windowSerializer,
			inputFieldTypes,
			accumulatorTypes,
			aggResultTypes,
			windowPropertyTypes,
			rowtimeIndex,
			sendRetraction,
			allowedLateness,
			enableSkipSameUBUA,
			countBundleTrigger);
	}

	@Override
	public void open() throws Exception {
		super.open();
		dataBuffer = new HashMap<>();
		getRuntimeContext().getMetricGroup().gauge("windowBundleRatio", (Gauge<Double>) () -> {
			int numOfKeys = 0;
			for (Map<K, List<BaseRow>> map : dataBuffer.values()) {
				numOfKeys += map.size();
			}
			if (numOfKeys == 0) {
				return 0.0;
			} else {
				return 1.0 * numOfElements / numOfKeys / dataBuffer.size();
			}
		});
		inputRowSerializer = new BaseRowSerializer(getExecutionConfig(), inputFieldTypes);
	}

	@Override
	protected void prepareAggregateForEmit(W window) throws Exception {
		windowFunction.prepareAggregateAccumulatorForEmit(window);
		Map<K, List<BaseRow>> windowDatas = dataBuffer.get(window);
		if (windowDatas != null) {
			List<BaseRow> bundleList = windowDatas.get(currentKey());
			if (bundleList != null) {
				windowState.setCurrentNamespace(window);
				BaseRow acc = windowState.value();
				if (acc == null) {
					acc = aggWindowAggregator.createAccumulators();
				}
				aggWindowAggregator.setAccumulators(window, acc);

				for (BaseRow inputRow : bundleList) {
					if (BaseRowUtil.isAccumulateMsg(inputRow)) {
						aggWindowAggregator.accumulate(inputRow);
					} else {
						aggWindowAggregator.retract(inputRow);
					}
				}
				acc = aggWindowAggregator.getAccumulators();
				windowState.update(acc);
				windowDatas.remove(currentKey());
			}
		}
	}

	@Override
	protected boolean processElement(BaseRow inputRow, long timestamp) throws Exception {
		BaseRow copyedInputRow = null;
		// the windows which the input row should be placed into
		Collection<W> affectedWindows = windowFunction.assignStateNamespace(inputRow, timestamp);
		boolean isElementDropped = true;
		if (affectedWindows.size() > 0) {
			copyedInputRow = inputRowSerializer.copy(inputRow);
		}
		for (W window : affectedWindows) {
			isElementDropped = false;
			Map<K, List<BaseRow>> windowDatas = dataBuffer.get(window);
			List<BaseRow> bundleList;
			if (windowDatas == null) {
				windowDatas = new HashMap<>();
				dataBuffer.put(window, windowDatas);
				bundleList = new LinkedList<>();
				windowDatas.put(currentKey(), bundleList);
			} else {
				bundleList = windowDatas.get(currentKey());
				if (bundleList == null) {
					bundleList = new LinkedList<>();
					windowDatas.put(currentKey(), bundleList);
				}
			}
			bundleList.add(copyedInputRow);
		}
		return isElementDropped;
	}

	/**
	 * update the bundle data to state.
	 */
	@Override
	public void finishBundle() throws Exception {
		Object currentKey = getCurrentKey();
		Iterator<Map.Entry<W, Map<K, List<BaseRow>>>> aggDataIterator = dataBuffer.entrySet().iterator();
		if (!dataBuffer.isEmpty()) {
			numOfElements = 0;
		}
		while (aggDataIterator.hasNext()) {
			Map.Entry<W, Map<K, List<BaseRow>>> windowDatas = aggDataIterator.next();
			W window = windowDatas.getKey();
			Iterator<Map.Entry<K, List<BaseRow>>> keyAccIterator = windowDatas.getValue().entrySet().iterator();
			while (keyAccIterator.hasNext()) {
				Map.Entry<K, List<BaseRow>> keyAccs = keyAccIterator.next();
				setCurrentKey(keyAccs.getKey());
				windowState.setCurrentNamespace(window);
				BaseRow windowStateAcc = windowState.value();
				if (windowStateAcc == null) {
					windowStateAcc = aggWindowAggregator.createAccumulators();
				}
				aggWindowAggregator.setAccumulators(window, windowStateAcc);
				for (BaseRow inputRow : keyAccs.getValue()) {
					if (BaseRowUtil.isAccumulateMsg(inputRow)) {
						aggWindowAggregator.accumulate(inputRow);
					} else {
						aggWindowAggregator.retract(inputRow);
					}
				}
				windowState.update(aggWindowAggregator.getAccumulators());
				keyAccIterator.remove();
			}
			aggDataIterator.remove();
		}
		if (currentKey != null) {
			setCurrentKey(currentKey);
		}
		bundleTrigger.reset();
	}
}
