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

package org.apache.flink.streaming.connectors.kafka.internals;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.core.testutils.CheckedThread;
import org.apache.flink.core.testutils.OneShotLatch;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.taskexecutor.TestGlobalAggregateManager;
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks;
import org.apache.flink.streaming.api.functions.AssignerWithPunctuatedWatermarks;
import org.apache.flink.streaming.api.functions.source.SourceFunction.SourceContext;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.connectors.kafka.testutils.TestSourceContext;
import org.apache.flink.streaming.runtime.tasks.TestProcessingTimeService;
import org.apache.flink.util.SerializedValue;

import org.junit.Test;
import org.mockito.Mockito;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Tests for the {@link AbstractFetcher}.
 */
@SuppressWarnings("serial")
public class AbstractFetcherTest {

	@Test
	public void testIgnorePartitionStateSentinelInSnapshot() throws Exception {
		final String testTopic = "test topic name";
		Map<KafkaTopicPartition, Long> originalPartitions = new HashMap<>();
		originalPartitions.put(new KafkaTopicPartition(testTopic, 1), KafkaTopicPartitionStateSentinel.LATEST_OFFSET);
		originalPartitions.put(new KafkaTopicPartition(testTopic, 2), KafkaTopicPartitionStateSentinel.GROUP_OFFSET);
		originalPartitions.put(new KafkaTopicPartition(testTopic, 3), KafkaTopicPartitionStateSentinel.EARLIEST_OFFSET);

		TestSourceContext<Long> sourceContext = new TestSourceContext<>();

		TestFetcher<Long> fetcher = new TestFetcher<>(
			sourceContext,
			originalPartitions,
			null,
			getMockStreamingRuntimeContext());

		synchronized (sourceContext.getCheckpointLock()) {
			HashMap<KafkaTopicPartition, Long> currentState = fetcher.snapshotCurrentState();
			fetcher.commitInternalOffsetsToKafka(currentState, new KafkaCommitCallback() {
				@Override
				public void onSuccess() {
				}

				@Override
				public void onException(Throwable cause) {
					throw new RuntimeException("Callback failed", cause);
				}
			});

			assertTrue(fetcher.getLastCommittedOffsets().isPresent());
			assertEquals(Collections.emptyMap(), fetcher.getLastCommittedOffsets().get());
		}
	}

	// ------------------------------------------------------------------------
	//   Record emitting tests
	// ------------------------------------------------------------------------

	@Test
	public void testSkipCorruptedRecord() throws Exception {
		final String testTopic = "test topic name";
		Map<KafkaTopicPartition, Long> originalPartitions = new HashMap<>();
		originalPartitions.put(new KafkaTopicPartition(testTopic, 1), KafkaTopicPartitionStateSentinel.LATEST_OFFSET);

		TestSourceContext<Long> sourceContext = new TestSourceContext<>();

		TestFetcher<Long> fetcher = new TestFetcher<>(
			sourceContext,
			originalPartitions,
			null,
			getMockStreamingRuntimeContext());

		final KafkaTopicPartitionState<Long, Object> partitionStateHolder = fetcher.subscribedPartitionStates().get(0);

		fetcher.emitRecord(1L, partitionStateHolder, 1L);
		fetcher.emitRecord(2L, partitionStateHolder, 2L);
		assertEquals(2L, sourceContext.getLatestElement().getValue().longValue());
		assertEquals(2L, partitionStateHolder.getOffset());

		// emit null record
		fetcher.emitRecord(null, partitionStateHolder, 3L);
		assertEquals(2L, sourceContext.getLatestElement().getValue().longValue()); // the null record should be skipped
		assertEquals(3L, partitionStateHolder.getOffset()); // the offset in state still should have advanced
	}

	@Test
	public void testConcurrentPartitionsDiscoveryAndLoopFetching() throws Exception {
		// test data
		final KafkaTopicPartition testPartition = new KafkaTopicPartition("test", 42);

		// ----- create the test fetcher -----

		SourceContext<String> sourceContext = new TestSourceContext<>();
		Map<KafkaTopicPartition, Long> partitionsWithInitialOffsets =
			Collections.singletonMap(testPartition, KafkaTopicPartitionStateSentinel.GROUP_OFFSET);

		final OneShotLatch fetchLoopWaitLatch = new OneShotLatch();
		final OneShotLatch stateIterationBlockLatch = new OneShotLatch();

		final TestFetcher<String> fetcher = new TestFetcher<>(
			sourceContext,
			partitionsWithInitialOffsets,
			null, /* watermark strategy */
			getMockStreamingRuntimeContext(),
			fetchLoopWaitLatch,
			stateIterationBlockLatch);

		// ----- run the fetcher -----

		final CheckedThread checkedThread = new CheckedThread() {
			@Override
			public void go() throws Exception {
				fetcher.runFetchLoop();
			}
		};
		checkedThread.start();

		// wait until state iteration begins before adding discovered partitions
		fetchLoopWaitLatch.await();
		fetcher.addDiscoveredPartitions(Collections.singletonList(testPartition));

		stateIterationBlockLatch.trigger();
		checkedThread.sync();
	}

	// ------------------------------------------------------------------------
	//  Test mocks
	// ------------------------------------------------------------------------

	private static final class TestFetcher<T> extends AbstractFetcher<T, Object> {
		Map<KafkaTopicPartition, Long> lastCommittedOffsets = null;

		private final OneShotLatch fetchLoopWaitLatch;
		private final OneShotLatch stateIterationBlockLatch;

		TestFetcher(
				SourceContext<T> sourceContext,
				Map<KafkaTopicPartition, Long> assignedPartitionsWithStartOffsets,
				SerializedValue<WatermarkStrategy<T>> watermarkStrategy,
				StreamingRuntimeContext streamingRuntimeContext) throws Exception {

			this(
				sourceContext,
				assignedPartitionsWithStartOffsets,
				watermarkStrategy,
				streamingRuntimeContext,
				null,
				null);
		}

		TestFetcher(
				SourceContext<T> sourceContext,
				Map<KafkaTopicPartition, Long> assignedPartitionsWithStartOffsets,
				SerializedValue<WatermarkStrategy<T>> watermarkStrategy,
				StreamingRuntimeContext streamingRuntimeContext,
				OneShotLatch fetchLoopWaitLatch,
				OneShotLatch stateIterationBlockLatch) throws Exception {

			super(
				sourceContext,
				assignedPartitionsWithStartOffsets,
				watermarkStrategy,
				streamingRuntimeContext,
				new UnregisteredMetricsGroup(),
				false);

			this.fetchLoopWaitLatch = fetchLoopWaitLatch;
			this.stateIterationBlockLatch = stateIterationBlockLatch;
		}

		/**
		 * Emulation of partition's iteration which is required for
		 * {@link AbstractFetcherTest#testConcurrentPartitionsDiscoveryAndLoopFetching}.
		 */
		@Override
		public void runFetchLoop() throws Exception {
			if (fetchLoopWaitLatch != null) {
				for (KafkaTopicPartitionState<?, ?> ignored : subscribedPartitionStates()) {
					fetchLoopWaitLatch.trigger();
					stateIterationBlockLatch.await();
				}
			} else {
				throw new UnsupportedOperationException();
			}
		}

		@Override
		public void cancel() {
			throw new UnsupportedOperationException();
		}

		@Override
		public Object createKafkaPartitionHandle(KafkaTopicPartition partition) {
			return new Object();
		}

		@Override
		protected void doCommitInternalOffsetsToKafka(
				Map<KafkaTopicPartition, Long> offsets,
				@Nonnull KafkaCommitCallback callback) {
			lastCommittedOffsets = offsets;
			callback.onSuccess();
		}

		public Optional<Map<KafkaTopicPartition, Long>> getLastCommittedOffsets() {
			return Optional.ofNullable(lastCommittedOffsets);
		}
	}

	// ------------------------------------------------------------------------

	@SuppressWarnings("deprecation")
	private static class PeriodicTestExtractor implements AssignerWithPeriodicWatermarks<Long> {

		private volatile long maxTimestamp = Long.MIN_VALUE;

		@Override
		public long extractTimestamp(Long element, long previousElementTimestamp) {
			maxTimestamp = Math.max(maxTimestamp, element);
			return element;
		}

		@Nullable
		@Override
		public Watermark getCurrentWatermark() {
			return new Watermark(maxTimestamp);
		}
	}

	@SuppressWarnings("deprecation")
	private static class PunctuatedTestExtractor implements AssignerWithPunctuatedWatermarks<Long> {

		@Override
		public long extractTimestamp(Long element, long previousElementTimestamp) {
			return element;
		}

		@Nullable
		@Override
		public Watermark checkAndGetNextWatermark(Long lastElement, long extractedTimestamp) {
			return extractedTimestamp % 3 == 0 ? new Watermark(extractedTimestamp) : null;
		}

	}

	private StreamingRuntimeContext getMockStreamingRuntimeContext() {
		return getMockStreamingRuntimeContext(0, new TestProcessingTimeService());
	}

	private StreamingRuntimeContext getMockStreamingRuntimeContext(long autoWatermarkInterval, TestProcessingTimeService processingTimeProvider) {
		StreamingRuntimeContext streamingRuntimeContext = Mockito.mock(StreamingRuntimeContext.class);

		Mockito.when(streamingRuntimeContext.getGlobalAggregateManager()).thenReturn(new TestGlobalAggregateManager());
		Mockito.when(streamingRuntimeContext.getExecutionId()).thenReturn(new ExecutionAttemptID());
		Mockito.when(streamingRuntimeContext.getProcessingTimeService()).thenReturn(processingTimeProvider);
		Mockito.when(streamingRuntimeContext.getUserCodeClassLoader()).thenReturn(TestFetcher.class.getClassLoader());
		Mockito.when(streamingRuntimeContext.getExecutionConfig()).thenReturn(
			new ExecutionConfig().setAutoWatermarkInterval(autoWatermarkInterval));
		return streamingRuntimeContext;
	}
}
