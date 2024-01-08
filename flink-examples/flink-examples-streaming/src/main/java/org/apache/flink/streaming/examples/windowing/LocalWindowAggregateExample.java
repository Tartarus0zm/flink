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

package org.apache.flink.streaming.examples.windowing;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.TimeCharacteristic;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.WindowAssigner;
import org.apache.flink.streaming.api.windowing.time.Time;

/**
 * An example of using a local window aggregate. The data is first aggregated locally through the
 * local window aggregate operator, and then globally through the window operator
 */
public class LocalWindowAggregateExample {
	public static void main(String[] args) throws Exception {
		final ParameterTool params = ParameterTool.fromArgs(args);
		final long batchSize = params.getLong("batchSize", 5000L);
		final long windowSize = params.getLong("windowSize", batchSize * 4);

		// set up the execution environment
		final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
		env.setStreamTimeCharacteristic(TimeCharacteristic.ProcessingTime);

		DataStreamSource<Tuple3<String, Integer, Long>> dataStreamSource =
				env.addSource(new MySource(batchSize, windowSize));
		AggregateFunction aggregateFunction = new SumAggregateFunction();
		KeySelector<Tuple3<String, Integer, Long>, String> keySelector = value -> value.f0;
		WindowAssigner windowAssigner =
				TumblingProcessingTimeWindows.of(Time.milliseconds(windowSize));
		WindowAssigner batchAssigner =
				TumblingProcessingTimeWindows.of(Time.milliseconds(batchSize));

		dataStreamSource
				.setParallelism(3)
				.forward()
				.localWindowAggregate(aggregateFunction, batchAssigner, keySelector)
				.setParallelism(3)
				.keyBy(keySelector)
				.window(windowAssigner)
				.aggregate(aggregateFunction)
				.setParallelism(2)
				.print()
				.setParallelism(1);
		env.execute("LocalWindowAggregateExample");
	}

	static class MySource extends RichParallelSourceFunction<Tuple3<String, Integer, Long>> {
		private long batchSize;
		private long windowSize;
		private long subIndex;

		public MySource(long batchSize, long windowSize) {
			this.batchSize = batchSize;
			this.windowSize = windowSize;
		}

		@Override
		public void open(Configuration parameters) throws Exception {
			super.open(parameters);
			this.subIndex = getRuntimeContext().getIndexOfThisSubtask();
		}

		@Override
		public void run(SourceContext<Tuple3<String, Integer, Long>> ctx) throws Exception {
			// Waiting for the job to running
			Thread.sleep(10000);
			Thread.sleep(System.currentTimeMillis() % windowSize);
			ctx.collect(Tuple3.of("a", 1, subIndex));
			ctx.collect(Tuple3.of("b", 1, subIndex));
			ctx.collect(Tuple3.of("b", 1, subIndex));
			Thread.sleep(batchSize);
			ctx.collect(Tuple3.of("a", 1, subIndex));
			ctx.collect(Tuple3.of("a", 1, subIndex));
			Thread.sleep(windowSize + batchSize);
			ctx.collect(Tuple3.of("a", 1, subIndex));
			ctx.collect(Tuple3.of("b", 1, subIndex));
			// Waiting for printing window result
			Thread.sleep(windowSize + 10000);
		}

		@Override
		public void cancel() {}
	}

	static class SumAggregateFunction
			implements AggregateFunction<
					Tuple3<String, Integer, Long>,
					Tuple3<String, Integer, Long>,
					Tuple3<String, Integer, Long>> {

		@Override
		public Tuple3<String, Integer, Long> createAccumulator() {
			return Tuple3.of("", 0, 0L);
		}

		@Override
		public Tuple3<String, Integer, Long> add(
				Tuple3<String, Integer, Long> value, Tuple3<String, Integer, Long> accumulator) {
			accumulator.f0 = value.f0;
			accumulator.f1 += value.f1;
			accumulator.f2 = Math.max(value.f2, accumulator.f2);
			return accumulator;
		}

		@Override
		public Tuple3<String, Integer, Long> getResult(Tuple3<String, Integer, Long> accumulator) {
			return accumulator;
		}

		@Override
		public Tuple3<String, Integer, Long> merge(
				Tuple3<String, Integer, Long> a, Tuple3<String, Integer, Long> b) {
			b.f1 += a.f1;
			b.f2 = Math.max(a.f2, b.f2);
			return b;
		}
	}
}
