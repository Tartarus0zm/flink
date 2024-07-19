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

package org.apache.flink.table.planner.runtime.stream.sql;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.streaming.api.TimeCharacteristic;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.AssignerWithPunctuatedWatermarks;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.api.java.StreamTableEnvironment;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.BinaryString;
import org.apache.flink.table.dataformat.GenericRow;
import org.apache.flink.table.dataformat.util.BaseRowUtil;
import org.apache.flink.table.planner.runtime.utils.TestingRetractTableSink;
import org.apache.flink.table.runtime.typeutils.BaseRowTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.Row;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;

import javax.annotation.Nullable;

/**
 * Test for StreamTableEnvironment.
 */
public class StreamTableEnvironmentImplITCase {

	private StreamExecutionEnvironment env;
	private StreamTableEnvironment tEnv;

	@Before
	public void before() {
		env = StreamExecutionEnvironment.getExecutionEnvironment();
		EnvironmentSettings settings = EnvironmentSettings.newInstance().useBlinkPlanner().inStreamingMode().build();
		tEnv = StreamTableEnvironment.create(env, settings);
		DataStream<Tuple4<String, Long, Integer, Double>> source = env.addSource(new DataGenerater());
		tEnv.createTemporaryView("data", source, "str, long, int, double");
	}

	@Test
	@Ignore
	public void testRegisteRetractDataStream() throws Exception {
		Table retractTable = tEnv.sqlQuery("select str, count(1) as count_num from data group by str");
		DataStream<Tuple2<Boolean, Row>> retractDataStream = tEnv.toRetractStream(retractTable, Row.class);

		DataStream<BaseRow> retractToBaseRow = retractDataStream.map(
			new MapFunction<Tuple2<Boolean, Row>, BaseRow>() {
			@Override
			public BaseRow map(Tuple2<Boolean, Row> value) throws Exception {
				GenericRow baseRow = new GenericRow(value.f1.getArity());
				for (int i = 0; i < value.f1.getArity(); i++) {
					if (value.f1.getField(i) instanceof String) {
						baseRow.setField(i, BinaryString.fromString((String) value.f1.getField(i)));
					} else {
						baseRow.setField(i, value.f1.getField(i));
					}
				}
				if (value.f0) {
					BaseRowUtil.setAccumulate(baseRow);
				} else {
					BaseRowUtil.setRetract(baseRow);
				}
				return baseRow;
			}
		}).returns(BaseRowTypeInfo.of(RowType.of(
			new LogicalType[]{new VarCharType(), new BigIntType()}, new String[]{"str", "count_num"})));

		tEnv.createTemporaryViewForRetract("retract_data", retractToBaseRow, "str, count_num", true, true);
		Table result = tEnv.sqlQuery("select str, count_num from retract_data");
		TestingRetractTableSink sink = new TestingRetractTableSink();
		sink.emitDataStream(tEnv.toRetractStream(result, Row.class));
		tEnv.execute("test");
		// sink.getRawResults() is scala List, we use string to assertEquals.
		String expected = "(true,a13,1),(true,a12,1),(false,a12,1),(true,a12,2),(true,a11,1),(false,a11,1),(true,a11,2)";
		Assert.assertEquals(expected, sink.getRawResults().mkString(","));
	}

	@Test
	@Ignore
	public void testRegisteRetractDataStreamWithAggregate() throws Exception {
		Table retractTable = tEnv.sqlQuery("select str, count(1) as count_num from data group by str");
		DataStream<Tuple2<Boolean, Row>> retractDataStream = tEnv.toRetractStream(retractTable, Row.class);

		DataStream<BaseRow> retractToBaseRow = retractDataStream.map(
			new MapFunction<Tuple2<Boolean, Row>, BaseRow>() {
				@Override
				public BaseRow map(Tuple2<Boolean, Row> value) throws Exception {
					GenericRow baseRow = new GenericRow(value.f1.getArity());
					for (int i = 0; i < value.f1.getArity(); i++) {
						if (value.f1.getField(i) instanceof String) {
							baseRow.setField(i, BinaryString.fromString((String) value.f1.getField(i)));
						} else {
							baseRow.setField(i, value.f1.getField(i));
						}
					}
					if (value.f0) {
						BaseRowUtil.setAccumulate(baseRow);
					} else {
						BaseRowUtil.setRetract(baseRow);
					}
					return baseRow;
				}
			}).returns(BaseRowTypeInfo.of(RowType.of(
			new LogicalType[]{new VarCharType(), new BigIntType()}, new String[]{"str", "count_num"})));

		tEnv.createTemporaryViewForRetract("retract_data", retractToBaseRow, "str, count_num", true, true);
		Table result = tEnv.sqlQuery("select str, sum(count_num) from retract_data group by str");
		TestingRetractTableSink sink = new TestingRetractTableSink();
		sink.emitDataStream(tEnv.toRetractStream(result, Row.class));
		tEnv.execute("test");
		// sink.getRawResults() is scala List, we use string to assertEquals.
		String expected = "(true,a13,1),(true,a12,1),(false,a12,1),(true,a12,2),(true,a11,1),(false,a11,1),(true,a11,2)";
		Assert.assertEquals(expected, sink.getRawResults().mkString(","));
	}

	@Test
	@Ignore
	public void testRegisteRetractDataStreamWithWindowAggregate() throws Exception {
		env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime);
		tEnv.getConfig().getConfiguration().setBoolean(
			ExecutionConfigOptions.TABLE_EXEC_WINDOW_AGG_RETRACT_INPUT_STREAM_ENABLED, true);
		Table retractTable = tEnv.sqlQuery("select str, count(1) as count_num from data group by str");
		DataStream<Tuple2<Boolean, Row>> retractDataStream = tEnv.toRetractStream(retractTable, Row.class);

		DataStream<BaseRow> retractToBaseRow = retractDataStream.map(
			new MapFunction<Tuple2<Boolean, Row>, BaseRow>() {
				@Override
				public BaseRow map(Tuple2<Boolean, Row> value) throws Exception {
					GenericRow baseRow = new GenericRow(value.f1.getArity());
					for (int i = 0; i < value.f1.getArity(); i++) {
						if (value.f1.getField(i) instanceof String) {
							baseRow.setField(i, BinaryString.fromString((String) value.f1.getField(i)));
						} else {
							baseRow.setField(i, value.f1.getField(i));
						}
					}
					if (value.f0) {
						BaseRowUtil.setAccumulate(baseRow);
					} else {
						BaseRowUtil.setRetract(baseRow);
					}
					return baseRow;
				}
			}).returns(BaseRowTypeInfo.of(RowType.of(
			new LogicalType[]{new VarCharType(), new BigIntType()}, new String[]{"str", "count_num"})));

		DataStream baseRowWithWatermark = retractToBaseRow.assignTimestampsAndWatermarks(new AssignerWithPunctuatedWatermarks<BaseRow>() {
			@Nullable
			@Override
			public Watermark checkAndGetNextWatermark(BaseRow lastElement, long extractedTimestamp) {
				return new Watermark(extractedTimestamp);
			}

			@Override
			public long extractTimestamp(BaseRow element, long previousElementTimestamp) {
				if (element.getLong(1) > previousElementTimestamp) {
					return element.getLong(1);
				} else {
					return previousElementTimestamp;
				}
			}
		});

		tEnv.createTemporaryViewForRetract("retract_data", baseRowWithWatermark, "str, count_num, rowtime.rowtime", true, true);
		Table result = tEnv.sqlQuery("select str, sum(count_num) from retract_data group by str, tumble(rowtime, INTERVAL '0.005' SECOND)");
		TestingRetractTableSink sink = new TestingRetractTableSink();
		sink.emitDataStream(tEnv.toRetractStream(result, Row.class));
		tEnv.execute("test");
		// sink.getRawResults() is scala List, we use string to assertEquals.
		String expected = "(true,a13,1),(true,a12,4),(true,a11,4)";
		Assert.assertEquals(expected, sink.getRawResults().mkString(","));
	}

	private static class DataGenerater extends RichSourceFunction<Tuple4<String, Long, Integer, Double>> {

		@Override
		public void run(SourceContext sourceContext) throws Exception {
			sourceContext.collect(new Tuple4<String, Long, Integer, Double>("a11", 1L, 1, 1.1D));
			sourceContext.collect(new Tuple4<String, Long, Integer, Double>("a12", 2L, 2, 2.2D));
			sourceContext.collect(new Tuple4<String, Long, Integer, Double>("a13", 4L, 3, 3.3D));
			sourceContext.collect(new Tuple4<String, Long, Integer, Double>("a11", 6L, 4, 4.4D));
			sourceContext.collect(new Tuple4<String, Long, Integer, Double>("a12", 3L, 5, 5.5D));
		}

		@Override
		public void cancel() {
		}
	}
}
