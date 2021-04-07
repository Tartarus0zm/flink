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
import org.apache.flink.table.types.logical.LogicalType;

import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * A {@link AggregateWindowMiniBatchAccOperator} for grouped window aggregates with Mini-batch.
 *
 * <p>Window mini-batch with buffer aggregate function's accumulator.
 */
public class AggregateWindowMiniBatchAccOperator<K, W extends Window> extends AggregateWindowMiniBatchOperator<K, W> {

	private static final long serialVersionUID = 1L;

	// for mini-batch
	private NamespaceAggsHandleFunction<W> localAggWindowAggregator;
	private GeneratedNamespaceAggsHandleFunction<W> localGeneratedAggWindowAggregator;

	/** mini-batch cache for window agg. */
	private transient Map<W, Map<K, BaseRow>> accBuffer;

	AggregateWindowMiniBatchAccOperator(
			NamespaceAggsHandleFunction<W> localWindowAggregator,
			NamespaceAggsHandleFunction<W> globalWindowAggregator,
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
		super(globalWindowAggregator,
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
		this.localAggWindowAggregator = localWindowAggregator;
	}

	AggregateWindowMiniBatchAccOperator(
			GeneratedNamespaceAggsHandleFunction<W> localGeneratedAggWindowAggregator,
			GeneratedNamespaceAggsHandleFunction<W> globalGeneratedAggWindowAggregator,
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
		super(globalGeneratedAggWindowAggregator,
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
		this.localGeneratedAggWindowAggregator = localGeneratedAggWindowAggregator;
	}

	@Override
	protected void compileGeneratedCode() {
		super.compileGeneratedCode();
		// compile aggregator
		if (localGeneratedAggWindowAggregator != null) {
			localAggWindowAggregator =
				localGeneratedAggWindowAggregator.newInstance(getRuntimeContext().getUserCodeClassLoader());
		}
	}

	@Override
	public void open() throws Exception {
		super.open();
		accBuffer = new HashMap<>();
		getRuntimeContext().getMetricGroup().gauge("windowBundleRatio", (Gauge<Double>) () -> {
			int numOfKeys = 0;
			for (Map<K, BaseRow> map : accBuffer.values()) {
				numOfKeys += map.size();
			}
			if (numOfKeys == 0) {
				return 0.0;
			} else {
				return 1.0 * numOfElements / numOfKeys / accBuffer.size();
			}
		});
	}

	@Override
	protected void prepareAggregateForEmit(W window) throws Exception {
		windowState.setCurrentNamespace(window);
		BaseRow oldStateAcc = windowState.value();
		if (oldStateAcc == null) {
			oldStateAcc = aggWindowAggregator.createAccumulators();
		}
		aggWindowAggregator.setAccumulators(window, oldStateAcc);
		Map<K, BaseRow> keyAccs = accBuffer.get(window);
		if (keyAccs != null) {
			BaseRow bundleAcc = keyAccs.get(currentKey());
			if (bundleAcc != null) {
				aggWindowAggregator.merge(window, bundleAcc);
				BaseRow stateAcc = aggWindowAggregator.getAccumulators();
				windowState.update(stateAcc);
				keyAccs.remove(currentKey());
			}
		}
	}

	@Override
	protected boolean processElement(BaseRow inputRow, long timestamp) throws Exception {
		// the windows which the input row should be placed into
		Collection<W> affectedWindows = windowFunction.assignStateNamespace(inputRow, timestamp);
		boolean isElementDropped = true;
		for (W window : affectedWindows) {
			isElementDropped = false;
			Map<K, BaseRow> keyAccs = accBuffer.get(window);
			BaseRow bundleAcc;
			if (keyAccs == null) {
				keyAccs = new HashMap<>();
				accBuffer.put(window, keyAccs);
				bundleAcc = localAggWindowAggregator.createAccumulators();
			} else {
				bundleAcc = keyAccs.get(currentKey());
				if (bundleAcc == null) {
					bundleAcc = localAggWindowAggregator.createAccumulators();
				}
			}
			localAggWindowAggregator.setAccumulators(window, bundleAcc);
			if (BaseRowUtil.isAccumulateMsg(inputRow)) {
				localAggWindowAggregator.accumulate(inputRow);
			} else {
				localAggWindowAggregator.retract(inputRow);
			}
			keyAccs.put(currentKey(), localAggWindowAggregator.getAccumulators());
		}
		return isElementDropped;
	}

	/**
	 * update the bundle data to state.
	 */
	@Override
	public void finishBundle() throws Exception {
		Object currentKey = getCurrentKey();
		if (!accBuffer.isEmpty()) {
			numOfElements = 0;
		}
		Iterator<Map.Entry<W, Map<K, BaseRow>>> aggAccIterator = accBuffer.entrySet().iterator();
		while (aggAccIterator.hasNext()) {
			Map.Entry<W, Map<K, BaseRow>> windowAccs = aggAccIterator.next();
			W window = windowAccs.getKey();
			Iterator<Map.Entry<K, BaseRow>> keyAccIterator = windowAccs.getValue().entrySet().iterator();
			while (keyAccIterator.hasNext()) {
				Map.Entry<K, BaseRow> keyAcc = keyAccIterator.next();
				setCurrentKey(keyAcc.getKey());
				windowState.setCurrentNamespace(window);
				BaseRow windowStateAcc = windowState.value();
				if (windowStateAcc == null) {
					windowStateAcc = aggWindowAggregator.createAccumulators();
				}
				aggWindowAggregator.setAccumulators(window, windowStateAcc);
				aggWindowAggregator.merge(window, keyAcc.getValue());
				windowState.update(aggWindowAggregator.getAccumulators());
				keyAccIterator.remove();
			}
			aggAccIterator.remove();
		}

		if (currentKey != null) {
			setCurrentKey(currentKey);
		}
		bundleTrigger.reset();
	}

	@Override
	public void close() throws Exception {
		super.close();
		localAggWindowAggregator.close();
	}

	@Override
	public void dispose() throws Exception {
		if (!functionsClosed) {
			localAggWindowAggregator.close();
		}
		super.dispose();
	}
}
