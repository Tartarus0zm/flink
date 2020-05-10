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

package org.apache.flink.kwai.datapipeline.example;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.java.StreamTableEnvironment;

/**
 * a demo for data-pipeline table.
 */
public class KwaiDataPipelineExample {

	public static void main(String[] args) throws Exception {
		StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
		EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().useBlinkPlanner().inStreamingMode().build();
		StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, bsSettings);
		StringBuilder createDataPipelineTable = new StringBuilder();
		createDataPipelineTable.append("CREATE TABLE kwai_data_pipeline_sink (" +
			"  str1 string," +
			"  str2 string" +
			") WITH (" +
			"  'connector.type' = 'data-pipeline', " +
			"  'connector.address' = 'http://127.0.0.1:8080/test', " + // 请求地址,可以是http或rpc地址,视具体sender实现
			"  'connector.kwai.aaaaaa' = 'Custom parameters', " +
			"  'connector.impl' = 'org.apache.flink.kwai.datapipeline.example.KwaiPrintSender' " +
			")");
		tableEnv.sqlUpdate(createDataPipelineTable.toString());

		DataStream<Tuple2<String, String>> dataStream = env.addSource(new Data());
		tableEnv.createTemporaryView("data", dataStream, "str1, str2");

		tableEnv.sqlUpdate("insert into kwai_data_pipeline_sink select str1, str2 from data ");
		tableEnv.execute("Kwai Data Pipeline Example");
	}

	private static final class Data implements SourceFunction<Tuple2<String, String>> {
		@Override
		public void run(SourceContext<Tuple2<String, String>> var1) throws Exception {
			var1.collect(new Tuple2<>("a1", "b1"));
			var1.collect(new Tuple2<>("a2", "b2"));
			var1.collect(new Tuple2<>("a3", "b3"));
			var1.collect(new Tuple2<>("a4", "b4"));
			var1.collect(new Tuple2<>("a5", "b5"));
			var1.collect(new Tuple2<>("a6", "b6"));
			var1.collect(new Tuple2<>("a7", "b7"));
			var1.collect(new Tuple2<>("a8", "b8"));
			var1.collect(new Tuple2<>("a9", "b9"));
			var1.collect(new Tuple2<>("a10", "b10"));
			var1.collect(new Tuple2<>("a11", "b11"));
		}

		@Override
		public void cancel() {}
	}

}
