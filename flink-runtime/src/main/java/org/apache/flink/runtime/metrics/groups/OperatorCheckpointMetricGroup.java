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

package org.apache.flink.runtime.metrics.groups;

import org.apache.flink.metrics.Gauge;

/**
 * Metric group that contains shareable pre-defined checkpoint related metrics. The metrics registration is
 * forwarded to the parent operator metric group.
 */
public class OperatorCheckpointMetricGroup extends ProxyMetricGroup<OperatorMetricGroup> {

	private long rawCheckpointSyncDurationMillis;

	private long operatorCheckpointAsyncDurationMillis;

	private long keyedCheckpointAsyncDurationMillis;

	public OperatorCheckpointMetricGroup(OperatorMetricGroup parentMetricGroup) {
		super(parentMetricGroup);

		parentMetricGroup.gauge("rawCheckpointSyncDurationMillis",
				(Gauge<Long>) () -> rawCheckpointSyncDurationMillis);
		parentMetricGroup.gauge("operatorCheckpointSyncDurationMillis",
				(Gauge<Long>) () -> operatorCheckpointAsyncDurationMillis);
		parentMetricGroup.gauge("keyedCheckpointSyncDurationMillis",
				(Gauge<Long>) () -> keyedCheckpointAsyncDurationMillis);
	}

	public void updateRawCheckpointSyncDurationMillis(long rawCheckpointSyncDurationMillis) {
		this.rawCheckpointSyncDurationMillis = rawCheckpointSyncDurationMillis;
	}

	public void updateOperatorCheckpointSyncDurationMillis(long operatorCheckpointAsyncDurationMillis) {
		this.operatorCheckpointAsyncDurationMillis = operatorCheckpointAsyncDurationMillis;
	}

	public void updateKeyedCheckpointSyncDurationMillis(long keyedCheckpointAsyncDurationMillis) {
		this.keyedCheckpointAsyncDurationMillis = keyedCheckpointAsyncDurationMillis;
	}
}
