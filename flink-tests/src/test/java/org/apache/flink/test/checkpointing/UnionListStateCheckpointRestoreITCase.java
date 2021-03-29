/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.test.checkpointing;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.OperatorStateStore;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.client.ClientUtils;
import org.apache.flink.client.program.ClusterClient;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.filesystem.FsStateBackend;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.TimeCharacteristic;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.test.state.ManualWindowSpeedITCase;
import org.apache.flink.test.util.MiniClusterWithClientResource;
import org.apache.flink.testutils.junit.category.AlsoRunWithLegacyScheduler;
import org.apache.flink.util.TestLogger;

import org.apache.flink.shaded.guava18.com.google.common.collect.Lists;

import org.junit.ClassRule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Optional;
import java.util.Vector;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/**
 * IT case for UnionListState Checkpoint Restore.
 *
 */
@Category(AlsoRunWithLegacyScheduler.class)
@RunWith(Parameterized.class)
public class UnionListStateCheckpointRestoreITCase extends TestLogger {

	@Parameterized.Parameters
	public static List<Boolean> getMergeEnabled() {
		return Arrays.asList(true, false);
	}

	@Parameterized.Parameter
	public boolean mergeEnabled;

	private static final int NUM_OF_SLOT = 15;

	@ClassRule
	public static TemporaryFolder temporaryFolder = new TemporaryFolder();

	@Test(timeout = 15000)
	public void testNumToString() throws Exception {
		final File checkpointDir = temporaryFolder.newFolder();
		testExternalizedCheckpoints(
			checkpointDir,
			createFsStateBackend(checkpointDir),
			mergeEnabled,
			new StateGen() {

				private static final long serialVersionUID = -1199108343181372879L;

				@Override
				public List<String> getUnionListStates(int subtaskIndex) {
					return Lists.newArrayList(String.valueOf(subtaskIndex));
				}

				@Override
				public List<String> getListStates(int subtaskIndex) {
					return Lists.newArrayList(String.valueOf(subtaskIndex));
				}
			});
	}

	@Test(timeout = 15000)
	public void testSomeMissing() throws Exception {
		final File checkpointDir = temporaryFolder.newFolder();
		testExternalizedCheckpoints(
			checkpointDir,
			createFsStateBackend(checkpointDir),
			mergeEnabled,
			new StateGen() {

				private static final long serialVersionUID = -4324655875147077736L;

				@Override
				public List<String> getUnionListStates(int subtaskIndex) {
					if (subtaskIndex % 5 == 0) {
						return null;
					}
					return Lists.newArrayList(String.valueOf(subtaskIndex + 5));
				}

				@Override
				public List<String> getListStates(int subtaskIndex) {
					if (subtaskIndex % 4 == 0) {
						return null;
					}
					return Lists.newArrayList(String.valueOf(subtaskIndex + 3));
				}
			});
	}

	@Test(timeout = 15000)
	public void testSomeMissingSomeMultipleElement() throws Exception {
		final File checkpointDir = temporaryFolder.newFolder();
		testExternalizedCheckpoints(
			checkpointDir,
			createFsStateBackend(checkpointDir),
			mergeEnabled,
			new StateGen() {

				private static final long serialVersionUID = -4324655875147077736L;

				@Override
				public List<String> getUnionListStates(int subtaskIndex) {
					if (subtaskIndex % 4 == 0) {
						return null;
					}
					return Lists.newArrayList(String.valueOf(subtaskIndex + 2), String.valueOf(subtaskIndex % 3));
				}

				@Override
				public List<String> getListStates(int subtaskIndex) {
					if (subtaskIndex % 3 == 0) {
						return null;
					}
					return Lists.newArrayList(String.valueOf(subtaskIndex + 7), String.valueOf(subtaskIndex % 5));
				}
			});
	}

	private FsStateBackend createFsStateBackend(File checkpointDir) {
		return new FsStateBackend(checkpointDir.toURI().toString(), true);
	}

	private void testExternalizedCheckpoints(
		File checkpointDir,
		StateBackend backend,
		boolean mergeEnabled,
		StateGen stateGen) throws Exception {

		final Configuration config = new Configuration();

		System.setProperty(CheckpointingOptions.UNION_LIST_STATE_MERGE_ENABLED.key(), Boolean.toString(mergeEnabled));
		config.setBoolean(CheckpointingOptions.UNION_LIST_STATE_MERGE_ENABLED, mergeEnabled);

		final File savepointDir = temporaryFolder.newFolder();

		System.setProperty(CheckpointingOptions.CHECKPOINTS_DIRECTORY.key(), checkpointDir.toURI().toString());
		config.setString(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir.toURI().toString());
		config.setString(CheckpointingOptions.SAVEPOINT_DIRECTORY, savepointDir.toURI().toString());

		MiniClusterWithClientResource cluster = new MiniClusterWithClientResource(
			new MiniClusterResourceConfiguration.Builder()
				.setConfiguration(config)
				.setNumberTaskManagers(1)
				.setNumberSlotsPerTaskManager(NUM_OF_SLOT)
				.build());

		cluster.before();

		ClusterClient<?> client = cluster.getClusterClient();

		try {
			// main test sequence:  start job -> eCP -> restore job -> eCP -> restore job
			String firstExternalCheckpoint = runJobAndGetExternalizedCheckpoint(backend, 10, 0,
				stateGen, checkpointDir, null, client);
			assertNotNull(firstExternalCheckpoint);

			String secondExternalCheckpoint = runJobAndGetExternalizedCheckpoint(backend, 10, 10,
				stateGen, checkpointDir, firstExternalCheckpoint, client);
			assertNotNull(secondExternalCheckpoint);

			String thirdExternalCheckpoint = runJobAndGetExternalizedCheckpoint(backend, 12, 10,
				stateGen, checkpointDir, secondExternalCheckpoint, client);
			assertNotNull(thirdExternalCheckpoint);

			String fourthExternalCheckpoint = runJobAndGetExternalizedCheckpoint(backend, 7, 12,
				stateGen, checkpointDir, thirdExternalCheckpoint, client);
			assertNotNull(fourthExternalCheckpoint);
		} finally {
			cluster.after();
		}
	}

	private static String runJobAndGetExternalizedCheckpoint(
		StateBackend backend,
		int parallelism,
		int oldParallelism,
		StateGen stateGen,
		File checkpointDir,
		@Nullable String externalCheckpoint,
		ClusterClient<?> client) throws Exception {
		JobGraph initialJobGraph = getJobGraph(backend, parallelism, oldParallelism, stateGen, externalCheckpoint);
		StatefulNotifyingInfiniteTupleSource.sourceStartLatch = new CountDownLatch(parallelism);
		StatefulNotifyingInfiniteTupleSource.restoreLatch = new CountDownLatch(parallelism);
		StatefulNotifyingInfiniteTupleSource.listStateOfRestore = new Vector<>();

		ClientUtils.submitJob(client, initialJobGraph);

		// wait until all sources have been started
		StatefulNotifyingInfiniteTupleSource.sourceStartLatch.await();

		waitUntilExternalizedCheckpointCreated(checkpointDir, initialJobGraph.getJobID());
		client.cancel(initialJobGraph.getJobID()).get();
		waitUntilCanceled(initialJobGraph.getJobID(), client);

		return getExternalizedCheckpointCheckpointPath(checkpointDir, initialJobGraph.getJobID());
	}

	private static String getExternalizedCheckpointCheckpointPath(File checkpointDir, JobID jobId) throws IOException {
		Optional<Path> checkpoint = findExternalizedCheckpoint(checkpointDir, jobId);
		if (!checkpoint.isPresent()) {
			throw new AssertionError("No complete checkpoint could be found.");
		} else {
			return checkpoint.get().toString();
		}
	}

	private static void waitUntilExternalizedCheckpointCreated(File checkpointDir, JobID jobId) throws InterruptedException, IOException {
		while (true) {
			Thread.sleep(50);
			Optional<Path> externalizedCheckpoint = findExternalizedCheckpoint(checkpointDir, jobId);
			if (externalizedCheckpoint.isPresent()) {
				break;
			}
		}
	}

	private static Optional<Path> findExternalizedCheckpoint(File checkpointDir, JobID jobId) throws IOException {
		try (Stream<Path> checkpoints = Files.list(checkpointDir.toPath().resolve(jobId.toString()))) {
			return checkpoints
				.filter(path -> path.getFileName().toString().startsWith("chk-"))
				.filter(path -> {
					try (Stream<Path> checkpointFiles = Files.list(path)) {
						return checkpointFiles.anyMatch(child -> child.getFileName().toString().contains("meta"));
					} catch (IOException ignored) {
						return false;
					}
				})
				.findAny();
		}
	}

	private static void waitUntilCanceled(JobID jobId, ClusterClient<?> client) throws ExecutionException, InterruptedException {
		while (client.getJobStatus(jobId).get() != JobStatus.CANCELED) {
			Thread.sleep(50);
		}
	}

	private static JobGraph getJobGraph(
		StateBackend backend,
		int parallelism,
		int oldParallelism,
		StateGen stateGen,
		@Nullable String externalCheckpoint) {
		final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
		env.enableCheckpointing(500);
		env.setStateBackend(backend);
		env.setStreamTimeCharacteristic(TimeCharacteristic.IngestionTime);
		env.setParallelism(parallelism);
		env.getCheckpointConfig().enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

		env.addSource(new StatefulNotifyingInfiniteTupleSource(10_000, oldParallelism, stateGen))
			.filter(value -> value.f0.startsWith("Tuple 0"));

		StreamGraph streamGraph = env.getStreamGraph("Test");

		JobGraph jobGraph = streamGraph.getJobGraph();

		// recover from previous iteration?
		if (externalCheckpoint != null) {
			jobGraph.setSavepointRestoreSettings(SavepointRestoreSettings.forPath(externalCheckpoint));
		}

		return jobGraph;
	}

	/**
	 * Infinite source which notifies when all of its sub tasks have been started via the count down latch.
	 */
	public static class StatefulNotifyingInfiniteTupleSource extends ManualWindowSpeedITCase.InfiniteTupleSource
		implements CheckpointedFunction {

		private static final long serialVersionUID = 8120981235081181746L;

		private static final String UNION_LIST_STATE_NAME = "my-union-list-state";

		private static final String LIST_STATE_NAME = "my-list-state";

		private static CountDownLatch sourceStartLatch;

		private static CountDownLatch restoreLatch;

		private static List<String> listStateOfRestore;

		private transient ListState<String> unionListState;

		private transient ListState<String> listState;

		private final int oldParallelism;

		private final StateGen stateGen;

		public StatefulNotifyingInfiniteTupleSource(int numKeys, int oldParallelism, StateGen stateGen) {
			super(numKeys);
			this.oldParallelism = oldParallelism;
			this.stateGen = stateGen;
		}

		@Override
		public void run(SourceContext<Tuple2<String, Integer>> out) throws Exception {
			if (sourceStartLatch != null) {
				sourceStartLatch.countDown();
			}
			super.run(out);
		}

		@Override
		public void snapshotState(FunctionSnapshotContext context) throws Exception {
			unionListState.clear();
			listState.clear();
			int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();

			List<String> unionListStates = stateGen.getUnionListStates(subtaskIndex);
			if (unionListStates != null && !unionListStates.isEmpty()) {
				unionListState.addAll(unionListStates);
			}

			List<String> listStates = stateGen.getListStates(subtaskIndex);
			if (listStates != null && !listStates.isEmpty()) {
				listState.addAll(listStates);
			}
		}

		@Override
		public void initializeState(FunctionInitializationContext context) throws Exception {
			OperatorStateStore stateStore = context.getOperatorStateStore();
			this.unionListState = stateStore.getUnionListState(new ListStateDescriptor<>(
				UNION_LIST_STATE_NAME, String.class));
			this.listState = stateStore.getListState(new ListStateDescriptor<>(
				LIST_STATE_NAME, String.class));

			boolean restored = context.isRestored();
			if (!restored) {
				return;
			}

			checkRestoreUnionListState();
			checkRestoreListState();
		}

		private void checkRestoreUnionListState() throws Exception {
			// generate expectedState
			List<String> expectedState = new LinkedList<>();
			for (int subtaskIndex = 0; subtaskIndex < oldParallelism; subtaskIndex++) {
				List<String> states = stateGen.getUnionListStates(subtaskIndex);
				if (states == null) {
					continue;
				}
				expectedState.addAll(states);
			}

			// generate restoredState
			List<String> restoredState = new LinkedList<>();
			for (String state : unionListState.get()) {
				restoredState.add(state);
			}

			// check all element
			Collections.sort(expectedState);
			Collections.sort(restoredState);
			assertEquals(expectedState, restoredState);
		}

		private void checkRestoreListState() throws Exception {
			// generate restoredState
			for (String state : listState.get()) {
				listStateOfRestore.add(state);
			}
			restoreLatch.countDown();

			int curSubtaskIndex = getRuntimeContext().getIndexOfThisSubtask();
			if (curSubtaskIndex != 0) {
				return;
			}
			restoreLatch.await();

			// generate expectedState
			List<String> expectedState = new LinkedList<>();
			for (int subtaskIndex = 0; subtaskIndex < oldParallelism; subtaskIndex++) {
				List<String> states = stateGen.getListStates(subtaskIndex);
				if (states == null) {
					continue;
				}
				expectedState.addAll(states);
			}

			// check all element
			Collections.sort(expectedState);
			Collections.sort(listStateOfRestore);
			assertEquals(expectedState, listStateOfRestore);
		}
	}

	/**
	 * Generate state data.
	 */
	public interface StateGen extends Serializable {

		List<String> getUnionListStates(int subtaskIndex);

		List<String> getListStates(int subtaskIndex);

	}

}
