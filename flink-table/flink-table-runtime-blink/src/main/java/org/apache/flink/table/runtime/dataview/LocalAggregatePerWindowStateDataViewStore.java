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

package org.apache.flink.table.runtime.dataview;

import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.table.dataview.ListViewTypeInfo;
import org.apache.flink.table.dataview.MapViewTypeInfo;

/**
 * An implementation of StateDataViewStore for local window aggregates.
 * Local window not use state, this is an empty implementation.
 */
public class LocalAggregatePerWindowStateDataViewStore implements StateDataViewStore {
	private static final String NULL_STATE_POSTFIX = "_null_state";
	private final KeyedStateBackend<?> keyedStateBackend;
	private final TypeSerializer<?> windowSerializer;
	private final RuntimeContext ctx;

	public LocalAggregatePerWindowStateDataViewStore(
			KeyedStateBackend<?> keyedStateBackend,
			TypeSerializer<?> windowSerializer,
			RuntimeContext runtimeContext) {
		this.keyedStateBackend = keyedStateBackend;
		this.windowSerializer = windowSerializer;
		this.ctx = runtimeContext;
	}

	@Override
	public <N, UK, UV> StateMapView<N, UK, UV> getStateMapView(String stateName, MapViewTypeInfo<UK, UV> mapViewTypeInfo) throws Exception {
		throw new UnsupportedOperationException("Two-Stage local window not use map state!");
	}

	@Override
	public <N, V> StateListView<N, V> getStateListView(String stateName, ListViewTypeInfo<V> listViewTypeInfo) throws Exception {
		throw new UnsupportedOperationException("Two-Stage local window not use list state!");
	}

	@Override
	public RuntimeContext getRuntimeContext() {
		return ctx;
	}
}
