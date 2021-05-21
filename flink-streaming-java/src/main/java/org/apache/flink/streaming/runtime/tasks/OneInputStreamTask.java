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

package org.apache.flink.streaming.runtime.tasks;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MetricOptions;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.io.network.partition.consumer.InputGate;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.RecordLatency;
import org.apache.flink.runtime.metrics.groups.TaskIOMetricGroup;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.io.AbstractDataOutput;
import org.apache.flink.streaming.runtime.io.CheckpointedInputGate;
import org.apache.flink.streaming.runtime.io.InputGateUtil;
import org.apache.flink.streaming.runtime.io.InputProcessorUtil;
import org.apache.flink.streaming.runtime.io.PushingAsyncDataInput.DataOutput;
import org.apache.flink.streaming.runtime.io.StreamOneInputProcessor;
import org.apache.flink.streaming.runtime.io.StreamTaskInput;
import org.apache.flink.streaming.runtime.io.StreamTaskNetworkInput;
import org.apache.flink.streaming.runtime.metrics.WatermarkGauge;
import org.apache.flink.streaming.runtime.operators.windowing.WindowOperator;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.streamstatus.StatusWatermarkValve;
import org.apache.flink.streaming.runtime.streamstatus.StreamStatusMaintainer;

import javax.annotation.Nullable;

import java.io.IOException;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A {@link StreamTask} for executing a {@link OneInputStreamOperator}.
 */
@Internal
public class OneInputStreamTask<IN, OUT> extends StreamTask<OUT, OneInputStreamOperator<IN, OUT>> {

	private final WatermarkGauge inputWatermarkGauge = new WatermarkGauge();

	private StatusWatermarkValve statusWatermarkValve;

	/**
	 * Constructor for initialization, possibly with initial state (recovery / savepoint / etc).
	 *
	 * @param env The task environment for this task.
	 */
	public OneInputStreamTask(Environment env) {
		super(env);
	}

	/**
	 * Constructor for initialization, possibly with initial state (recovery / savepoint / etc).
	 *
	 * <p>This constructor accepts a special {@link TimerService}. By default (and if
	 * null is passes for the time provider) a {@link SystemProcessingTimeService DefaultTimerService}
	 * will be used.
	 *
	 * @param env The task environment for this task.
	 * @param timeProvider Optionally, a specific time provider to use.
	 */
	@VisibleForTesting
	public OneInputStreamTask(
			Environment env,
			@Nullable TimerService timeProvider) {
		super(env, timeProvider);
	}

	@Override
	public void init() throws Exception {
		StreamConfig configuration = getConfiguration();
		int numberOfInputs = configuration.getNumberOfInputs();

		if (numberOfInputs > 0) {
			CheckpointedInputGate inputGate = createCheckpointedInputGate();
			TaskIOMetricGroup taskIOMetricGroup = getEnvironment().getMetricGroup().getIOMetricGroup();
			taskIOMetricGroup.gauge("checkpointAlignmentTime", inputGate::getAlignmentDurationNanos);

			DataOutput<IN> output = createDataOutput();
			statusWatermarkValve = new StatusWatermarkValve(inputGate.getNumberOfInputChannels(), output);
			taskIOMetricGroup.gauge("watermarkAlignedChannelNum", statusWatermarkValve::getWatermarkAlignedChannelNum);
			taskIOMetricGroup.gauge("watermarkActiveChannelNum", statusWatermarkValve::getActiveChannelNum);
			StreamTaskInput<IN> input = createTaskInput(inputGate, output, statusWatermarkValve);
			taskIOMetricGroup.gauge("watermarkMaxDiffTime", () -> statusWatermarkValve.getWatermarkDifference());
			inputProcessor = new StreamOneInputProcessor<>(
				input,
				output,
				getCheckpointLock(),
				operatorChain);
		}
		headOperator.getMetricGroup().gauge(MetricNames.IO_CURRENT_INPUT_WATERMARK, this.inputWatermarkGauge);
		// wrap watermark gauge since registered metrics must be unique
		getEnvironment().getMetricGroup().gauge(MetricNames.IO_CURRENT_INPUT_WATERMARK, this.inputWatermarkGauge::getValue);
	}

	private CheckpointedInputGate createCheckpointedInputGate() throws IOException {
		InputGate[] inputGates = getEnvironment().getAllInputGates();
		InputGate inputGate = InputGateUtil.createInputGate(inputGates);

		return InputProcessorUtil.createCheckpointedInputGate(
			this,
			configuration.getCheckpointMode(),
			getEnvironment().getIOManager(),
			inputGate,
			getEnvironment().getTaskManagerInfo().getConfiguration(),
			getTaskNameWithSubtaskAndId());
	}

	private DataOutput<IN> createDataOutput() {
		return new StreamTaskNetworkOutput<>(
			headOperator,
			getStreamStatusMaintainer(),
			getCheckpointLock(),
			inputWatermarkGauge,
			setupNumRecordsInCounter(headOperator),
			getEnvironment().getMetricGroup().getIOMetricGroup(),
			getEnvironment().getTaskManagerInfo().getConfiguration());
	}

	private StreamTaskInput<IN> createTaskInput(CheckpointedInputGate inputGate,
												DataOutput<IN> output, StatusWatermarkValve statusWatermarkValve) {
		TypeSerializer<IN> inSerializer = configuration.getTypeSerializerIn1(getUserCodeClassLoader());
		return new StreamTaskNetworkInput<>(
			inputGate,
			inSerializer,
			getEnvironment().getIOManager(),
			statusWatermarkValve,
			0);
	}

	/**
	 * The network data output implementation used for processing stream elements
	 * from {@link StreamTaskNetworkInput} in one input processor.
	 */
	private static class StreamTaskNetworkOutput<IN> extends AbstractDataOutput<IN> {

		private final OneInputStreamOperator<IN, ?> operator;

		private final WatermarkGauge watermarkGauge;
		private final Counter numRecordsIn;

		private int recordProcessSamplingInterval;
		private long recordProcessLatencyGauge;
		private RecordLatency recordProcessLatency;

		private StreamTaskNetworkOutput(
				OneInputStreamOperator<IN, ?> operator,
				StreamStatusMaintainer streamStatusMaintainer,
				Object lock,
				WatermarkGauge watermarkGauge,
				Counter numRecordsIn,
				TaskIOMetricGroup metrics,
				Configuration taskManagerConfig) {
			super(streamStatusMaintainer, lock);

			this.operator = checkNotNull(operator);
			this.watermarkGauge = checkNotNull(watermarkGauge);
			this.numRecordsIn = checkNotNull(numRecordsIn);
			this.recordProcessSamplingInterval = taskManagerConfig.getInteger(MetricOptions.RECORD_PROCESS_TIME_SAMPLING_INTERVAL);
			if (recordProcessSamplingInterval > 0) {
				this.recordProcessLatency = metrics.gauge("recordProcessLatency", new RecordLatency(128));
			}
		}

		@Override
		public void emitRecord(StreamRecord<IN> record) throws Exception {
			if (recordProcessSamplingInterval > 0 && numRecordsIn.getCount() % recordProcessSamplingInterval == 0) {
				long start = System.currentTimeMillis();
				// now we can do the actual processing
				synchronized (lock) {
					processRecord(record);
					updateRecordProcessLatency(start);
				}
			} else {
				// now we can do the actual processing
				synchronized (lock) {
					processRecord(record);
				}
			}
		}

		private void processRecord(StreamRecord<IN> record) throws Exception {
			numRecordsIn.inc();
			operator.setKeyContextElement1(record);
			operator.processElement(record);
		}

		private void updateRecordProcessLatency(long start) {
			if (operator instanceof WindowOperator &&
				((WindowOperator) operator).isEmitted()) {
				((WindowOperator) operator).setEmitted(false);
				recordProcessLatencyGauge = ((WindowOperator) operator).getRecordProcessLatency();
			} else {
				recordProcessLatencyGauge = System.currentTimeMillis() - start;
			}
			recordProcessLatency.update(recordProcessLatencyGauge);
		}

		@Override
		public void emitWatermark(Watermark watermark) throws Exception {
			synchronized (lock) {
				watermarkGauge.setCurrentWatermark(watermark.getTimestamp());
				operator.processWatermark(watermark);
			}
		}

		@Override
		public void emitLatencyMarker(LatencyMarker latencyMarker) throws Exception {
			synchronized (lock) {
				operator.processLatencyMarker(latencyMarker);
			}
		}
	}
}
