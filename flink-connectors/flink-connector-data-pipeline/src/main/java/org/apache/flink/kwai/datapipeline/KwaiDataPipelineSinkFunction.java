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

package org.apache.flink.kwai.datapipeline;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.types.Row;

/**
 * Flink Sink to produce data into external system.
 */
public class KwaiDataPipelineSinkFunction extends RichSinkFunction<Row> implements CheckpointedFunction {

	private KwaiDataPipelineSender sender;

	public KwaiDataPipelineSinkFunction(KwaiDataPipelineSender sender) {
		this.sender = sender;
	}

	@Override
	public void snapshotState(FunctionSnapshotContext functionSnapshotContext) throws Exception {
		sender.flush();
	}

	@Override
	public void initializeState(FunctionInitializationContext functionInitializationContext) throws Exception {
		// nothing to do
	}

	@Override
	public void open(Configuration parameters) throws Exception {
		super.open(parameters);
		// nothing to do
	}

	@Override
	public void close() throws Exception {
		sender.close();
	}

	@Override
	public void invoke(Row value) throws Exception {
		sender.send(value);
	}
}
