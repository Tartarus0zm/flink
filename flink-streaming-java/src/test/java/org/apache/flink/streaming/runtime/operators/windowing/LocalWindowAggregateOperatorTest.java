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

package org.apache.flink.streaming.runtime.operators.windowing;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.TimeCharacteristic;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.ParallelSourceFunction;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.WindowAssigner;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.TestHarnessUtil;
import org.apache.flink.util.TestLogger;

import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;

import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * {@link LocalWindowAggregateOperator} tests.
 */
public class LocalWindowAggregateOperatorTest extends TestLogger {
	StreamExecutionEnvironment env;
	DataStreamSource<Tuple3<String, Integer, Long>> dataStreamSource;
	AggregateFunction aggregateFunction;
	KeySelector<Tuple3<String, Integer, Long>, String> keySelector;
	TypeInformation<String> keyType;
	LocalWindowAggregateOperator localOperator;
	KeyedOneInputStreamOperatorTestHarness<
					String, Tuple3<String, Integer, Long>, Tuple3<String, Integer, Long>>
			localTestHarness;
	private static long batchSize = 1000L;
	private static long windowSize = batchSize * 5;
	private ConcurrentLinkedQueue<Object> expectedOutput;

	@Before
	public void initEnv() {
		env = StreamExecutionEnvironment.getExecutionEnvironment();
		dataStreamSource = env.addSource(new MySource(batchSize, windowSize));
		aggregateFunction = new SumAggregateFunction();
		keySelector = value -> value.f0;
		keyType = BasicTypeInfo.STRING_TYPE_INFO;
		expectedOutput = new ConcurrentLinkedQueue<>();
	}

	public void initOperatorAndHarness(WindowAssigner windowAssigner) throws Exception {
		localOperator =
				new LocalWindowAggregateOperator(
						aggregateFunction,
						windowAssigner,
						keySelector);
		localTestHarness =
				new KeyedOneInputStreamOperatorTestHarness(localOperator, keySelector, keyType);
		localTestHarness.setup();
		localTestHarness.open();
	}

	@After
	public void close() throws Exception {
		if (null != localTestHarness) {
			localTestHarness.close();
		}
	}

	@Test
	public void testProcessingTimeLocalWindowAggregate() throws Exception {
		env.setStreamTimeCharacteristic(TimeCharacteristic.ProcessingTime);
		WindowAssigner windowAssigner =
				TumblingProcessingTimeWindows.of(Time.milliseconds(batchSize));
		initOperatorAndHarness(windowAssigner);

		localTestHarness.setProcessingTime(0);

		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 1000L), 1000L));
		localTestHarness.processWatermark(1000);
		localTestHarness.processElement(new StreamRecord(Tuple3.of("b", 1, 1000L), 1000L));
		localTestHarness.processElement(new StreamRecord(Tuple3.of("b", 1, 3000L), 3000L));
		localTestHarness.processWatermark(3000);

		localTestHarness.setProcessingTime(batchSize);

		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 2000L), 2000L));
		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 3000L), 3000L));
		localTestHarness.processElement(new StreamRecord(Tuple3.of("b", 1, 2000L), 2000L));

		expectedOutput.add(new Watermark(1000));
		expectedOutput.add(new Watermark(3000));
		expectedOutput.add(new StreamRecord(Tuple3.of("a", 1, 1000L)));
		expectedOutput.add(new StreamRecord(Tuple3.of("b", 2, 3000L)));
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());

		localTestHarness.prepareSnapshotPreBarrier(0L);
		expectedOutput.add(new StreamRecord(Tuple3.of("a", 2, 3000L)));
		expectedOutput.add(new StreamRecord(Tuple3.of("b", 1, 2000L)));
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());

		localTestHarness.setProcessingTime(batchSize + windowSize);
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());

		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 5000L), 5000L));
		localTestHarness.processElement(new StreamRecord(Tuple3.of("b", 1, 5000L), 5000L));
		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 4000L), 4000L));
		localTestHarness.processWatermark(5000);

		localTestHarness.setProcessingTime(batchSize + windowSize + windowSize);
		expectedOutput.add(new Watermark(5000));
		expectedOutput.add(new StreamRecord(Tuple3.of("a", 2, 5000L)));
		expectedOutput.add(new StreamRecord(Tuple3.of("b", 1, 5000L)));

		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());

		localTestHarness.processWatermark(Long.MAX_VALUE);
		expectedOutput.add(new Watermark(Long.MAX_VALUE));
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());

		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 7000L), 7000L));
		localTestHarness.setProcessingTime(batchSize + windowSize + windowSize + batchSize);
		expectedOutput.add(new StreamRecord(Tuple3.of("a", 1, 7000L)));
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());
	}

	@Test
	public void testEventTimeLocalWindowAggregate() throws Exception {
		env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime);
		WindowAssigner windowAssigner = TumblingEventTimeWindows.of(Time.milliseconds(batchSize));
		initOperatorAndHarness(windowAssigner);

		localTestHarness.setProcessingTime(0);
		localTestHarness.processWatermark(0);

		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 1000L), 1000L));
		localTestHarness.processWatermark(1000);

		expectedOutput.add(new Watermark(0));
		expectedOutput.add(new Watermark(1000));
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());

		localTestHarness.processElement(new StreamRecord(Tuple3.of("c", 1, 2000L), 2000L));
		localTestHarness.processElement(new StreamRecord(Tuple3.of("b", 1, 1000L), 1000L));
		localTestHarness.processElement(new StreamRecord(Tuple3.of("c", 1, 2999L), 2999L));

		localTestHarness.processWatermark(3000);

		expectedOutput.add(new StreamRecord(Tuple3.of("a", 1, 1000L), 1999));
		expectedOutput.add(new StreamRecord(Tuple3.of("b", 1, 1000L), 1999));
		expectedOutput.add(new StreamRecord(Tuple3.of("c", 2, 2999L), 2999));

		expectedOutput.add(new Watermark(3000));
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());

		localTestHarness.processElement(new StreamRecord(Tuple3.of("b", 1, 2000L), 2000L));
		expectedOutput.add(new StreamRecord(Tuple3.of("b", 1, 2000L), 2999));
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());

		localTestHarness.setProcessingTime(batchSize);

		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 2000L), 2000L));
		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 3000L), 3000L));
		localTestHarness.processElement(new StreamRecord(Tuple3.of("b", 1, 2000L), 2000L));

		expectedOutput.add(new StreamRecord(Tuple3.of("a", 1, 2000L), 2999));
		expectedOutput.add(new StreamRecord(Tuple3.of("b", 1, 2000L), 2999));
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());

		localTestHarness.prepareSnapshotPreBarrier(0L);
		expectedOutput.add(new StreamRecord(Tuple3.of("a", 1, 3000L), 3999));
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());

		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 4001L), 4001L));
		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 3001L), 3001L));

		localTestHarness.processElement(new StreamRecord(Tuple3.of("a", 1, 5001L), 5001L));
		localTestHarness.processWatermark(new Watermark(5000));

		expectedOutput.add(new StreamRecord(Tuple3.of("a", 1, 3001L), 3999));
		expectedOutput.add(new StreamRecord(Tuple3.of("a", 1, 4001L), 4999));

		expectedOutput.add(new Watermark(5000));
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());

		localTestHarness.processWatermark(new Watermark(Long.MAX_VALUE));

		expectedOutput.add(new StreamRecord(Tuple3.of("a", 1, 5001L), 5999));
		expectedOutput.add(new Watermark(Long.MAX_VALUE));
		TestHarnessUtil.assertOutputEquals(
				"Output was not correct.", expectedOutput, localTestHarness.getOutput());
	}

	@Ignore
	@Test
	public void testAPI() throws Exception {
		env.setStreamTimeCharacteristic(TimeCharacteristic.ProcessingTime);
		WindowAssigner batchAssigner =
				TumblingProcessingTimeWindows.of(Time.milliseconds(batchSize));
		WindowAssigner windowAssigner =
				TumblingProcessingTimeWindows.of(Time.milliseconds(windowSize));
		SingleOutputStreamOperator<Tuple3<String, Integer, Long>> dataStream =
				dataStreamSource
						.setParallelism(3)
						.forward()
						.localWindowAggregate(aggregateFunction, batchAssigner, keySelector)
						.setParallelism(3);
		SingleOutputStreamOperator<Tuple3<String, Integer, Long>> windowedStream =
				dataStream
						.keyBy(keySelector)
						.window(windowAssigner)
						.aggregate(aggregateFunction)
						.setParallelism(2);
		windowedStream.print().setParallelism(1);
		env.execute("testProcessTimeLocalWindowAggregate");
	}

	class SumAggregateFunction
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

	class MySource implements ParallelSourceFunction<Tuple3<String, Integer, Long>> {
		private long batchSize;
		private long windowSize;

		public MySource(long batchSize, long windowSize) {
			this.batchSize = batchSize;
			this.windowSize = windowSize;
		}

		@Override
		public void run(SourceContext<Tuple3<String, Integer, Long>> ctx) throws Exception {
			// Waiting for the job to running
			Thread.sleep(10000);
			Thread.sleep(System.currentTimeMillis() % windowSize);
			ctx.collect(Tuple3.of("a", 1, 1L));
			ctx.collect(Tuple3.of("b", 1, 3L));
			ctx.collect(Tuple3.of("b", 1, 2L));
			Thread.sleep(batchSize);
			ctx.collect(Tuple3.of("a", 1, 3L));
			ctx.collect(Tuple3.of("a", 1, 4L));
			Thread.sleep(windowSize + batchSize);
			ctx.collect(Tuple3.of("a", 1, 2L));
			ctx.collect(Tuple3.of("b", 1, 5L));
			// Waiting for printing window result
			Thread.sleep(windowSize + 10000);
		}

		@Override
		public void cancel() {}
	}
}
