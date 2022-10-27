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

package org.apache.flink.configuration;

import org.apache.flink.annotation.docs.Documentation;

import java.time.Duration;

/**
 * A collection of all configuration options that relate to checkpoints
 * and savepoints.
 */
public class CheckpointingOptions {

	// ------------------------------------------------------------------------
	//  general checkpoint and state backend options
	// ------------------------------------------------------------------------

	/** The state backend to be used to store and checkpoint state. */
	@Documentation.Section(
		value = Documentation.Sections.COMMON_STATE_BACKENDS,
		position = 1)
	public static final ConfigOption<String> STATE_BACKEND = ConfigOptions
			.key("state.backend")
			.noDefaultValue()
			.withDescription("The state backend to be used to store and checkpoint state.");

	/** The maximum number of completed checkpoints to retain.*/
	@Documentation.Section(Documentation.Sections.COMMON_STATE_BACKENDS)
	public static final ConfigOption<Integer> MAX_RETAINED_CHECKPOINTS = ConfigOptions
			.key("state.checkpoints.num-retained")
			.defaultValue(1)
			.withDescription("The maximum number of completed checkpoints to retain.");

	/** Option whether the state backend should use an asynchronous snapshot method where
	 * possible and configurable.
	 *
	 * <p>Some state backends may not support asynchronous snapshots, or only support
	 * asynchronous snapshots, and ignore this option. */
	@Documentation.Section(Documentation.Sections.EXPERT_STATE_BACKENDS)
	public static final ConfigOption<Boolean> ASYNC_SNAPSHOTS = ConfigOptions
			.key("state.backend.async")
			.defaultValue(true)
			.withDescription("Option whether the state backend should use an asynchronous snapshot method where" +
				" possible and configurable. Some state backends may not support asynchronous snapshots, or only support" +
				" asynchronous snapshots, and ignore this option.");

	/** Option whether the state backend should create incremental checkpoints,
	 * if possible. For an incremental checkpoint, only a diff from the previous
	 * checkpoint is stored, rather than the complete checkpoint state.
	 *
	 * <p>Some state backends may not support incremental checkpoints and ignore
	 * this option.*/
	@Documentation.Section(Documentation.Sections.COMMON_STATE_BACKENDS)
	public static final ConfigOption<Boolean> INCREMENTAL_CHECKPOINTS = ConfigOptions
			.key("state.backend.incremental")
			.defaultValue(false)
			.withDescription("Option whether the state backend should create incremental checkpoints, if possible. For" +
				" an incremental checkpoint, only a diff from the previous checkpoint is stored, rather than the" +
				" complete checkpoint state. Some state backends may not support incremental checkpoints and ignore" +
				" this option.");

	/**
	 * This option configures local recovery for this state backend. By default, local recovery is deactivated.
	 *
	 * <p>Local recovery currently only covers keyed state backends.
	 * Currently, MemoryStateBackend does not support local recovery and ignore
	 * this option.
	 */
	@Documentation.Section(Documentation.Sections.COMMON_STATE_BACKENDS)
	public static final ConfigOption<Boolean> LOCAL_RECOVERY = ConfigOptions
			.key("state.backend.local-recovery")
			.defaultValue(false)
			.withDescription("This option configures local recovery for this state backend. By default, local recovery is " +
				"deactivated. Local recovery currently only covers keyed state backends. Currently, MemoryStateBackend does " +
				"not support local recovery and ignore this option.");

	/**
	 * The config parameter defining the root directories for storing file-based state for local recovery.
	 *
	 * <p>Local recovery currently only covers keyed state backends.
	 * Currently, MemoryStateBackend does not support local recovery and ignore
	 * this option.
	 */
	@Documentation.Section(Documentation.Sections.COMMON_STATE_BACKENDS)
	public static final ConfigOption<String> LOCAL_RECOVERY_TASK_MANAGER_STATE_ROOT_DIRS = ConfigOptions
			.key("taskmanager.state.local.root-dirs")
			.noDefaultValue()
			.withDescription("The config parameter defining the root directories for storing file-based state for local " +
				"recovery. Local recovery currently only covers keyed state backends. Currently, MemoryStateBackend does " +
				"not support local recovery and ignore this option");

	// ------------------------------------------------------------------------
	//  Options specific to the file-system-based state backends
	// ------------------------------------------------------------------------

	/** The default directory for savepoints. Used by the state backends that write
	 * savepoints to file systems (MemoryStateBackend, FsStateBackend, RocksDBStateBackend). */
	@Documentation.Section(
		value = Documentation.Sections.COMMON_STATE_BACKENDS,
		position = 3)
	public static final ConfigOption<String> SAVEPOINT_DIRECTORY = ConfigOptions
			.key("state.savepoints.dir")
			.noDefaultValue()
			.withDeprecatedKeys("savepoints.state.backend.fs.dir")
			.withDescription("The default directory for savepoints. Used by the state backends that write savepoints to" +
				" file systems (MemoryStateBackend, FsStateBackend, RocksDBStateBackend).");

	/** The default directory used for storing the data files and meta data of checkpoints in a Flink supported filesystem.
	 * The storage path must be accessible from all participating processes/nodes(i.e. all TaskManagers and JobManagers).*/
	@Documentation.Section(
		value = Documentation.Sections.COMMON_STATE_BACKENDS,
		position = 2)
	public static final ConfigOption<String> CHECKPOINTS_DIRECTORY = ConfigOptions
			.key("state.checkpoints.dir")
			.noDefaultValue()
			.withDeprecatedKeys("state.backend.fs.checkpointdir")
			.withDescription("The default directory used for storing the data files and meta data of checkpoints " +
				"in a Flink supported filesystem. The storage path must be accessible from all participating processes/nodes" +
				"(i.e. all TaskManagers and JobManagers).");

	/** The minimum size of state data files. All state chunks smaller than that
	 * are stored inline in the root checkpoint metadata file. */
	@Documentation.Section(Documentation.Sections.EXPERT_STATE_BACKENDS)
	public static final ConfigOption<Integer> FS_SMALL_FILE_THRESHOLD = ConfigOptions
			.key("state.backend.fs.memory-threshold")
			.defaultValue(20 * 1024)
			.withDescription("The minimum size of state data files. All state chunks smaller than that are stored" +
				" inline in the root checkpoint metadata file.");

	/**
	 * If true, JM will merge all UnionListState to a StreamStateHandle.
	 */
	@Documentation.Section(Documentation.Sections.EXPERT_STATE_BACKENDS)
	public static final ConfigOption<Boolean> UNION_LIST_STATE_MERGE_ENABLED = ConfigOptions
		.key("state.backend.union-list-state-merge.enabled")
		.booleanType()
		.defaultValue(false)
		.withDescription("If true, JM will merge all UnionListState to a StreamStateHandle.");

	/**
	 * The thread count of union list state merge.
	 */
	@Documentation.Section(Documentation.Sections.EXPERT_STATE_BACKENDS)
	public static final ConfigOption<Integer> UNION_LIST_STATE_MERGE_THREAD_COUNT = ConfigOptions
		.key("state.backend.union-list-state-merge.thread.count")
		.intType()
		.defaultValue(50)
		.withDescription("The thread count of union list state merge.");

	/**
	 * The minimum size of state data files.
	 */
	@Documentation.Section(Documentation.Sections.EXPERT_STATE_BACKENDS)
	public static final ConfigOption<MemorySize> UNION_LIST_STATE_MERGE_FILE_THRESHOLD = ConfigOptions
		.key("state.backend.union-list-state-merge.fs.memory-threshold")
		.memoryType()
		.defaultValue(MemorySize.parse("1 MB"))
		.withDescription("The minimum size of state data files.");

	/**
	 * The default size of the write buffer for the checkpoint streams that write to file systems.
	 */
	@Documentation.Section(Documentation.Sections.EXPERT_STATE_BACKENDS)
	public static final ConfigOption<Integer> FS_WRITE_BUFFER_SIZE = ConfigOptions
		.key("state.backend.fs.write-buffer-size")
		.defaultValue(4 * 1024)
		.withDescription(String.format("The default size of the write buffer for the checkpoint streams that write to file systems. " +
			"The actual write buffer size is determined to be the maximum of the value of this option and option '%s'.", FS_SMALL_FILE_THRESHOLD.key()));

	/**
	 * The replication factor for each checkpoint file.
	 */
	public static final ConfigOption<Integer> CHECKPOINT_FILE_REPLICATION_FACTOR = ConfigOptions
		.key("checkpoint.file.replication.factor")
		.intType()
		.defaultValue(3);

	// No use jobmanager.execution.failover-strategy in order to be compatible with apache flink.
	// Put it here so that fink-runtime can use it.
	public static final ConfigOption<Boolean> APPROXIMATE_LOCAL_RECOVERY =
		ConfigOptions.key("execution.checkpointing.approximate-local-recovery")
			.booleanType()
			.defaultValue(false)
			.withDescription("If enabled, a job can recover the failed task without failing the whole job." +
				" Exactly-once is not guaranteed in this way.");

	public static final ConfigOption<String> PERIODIC_SAVEPOINT_DIRECTORY = ConfigOptions
		.key("state.periodic-savepoints.dir")
		.noDefaultValue()
		.withDescription("The directory for periodic savepoints. " +
			"If not set, flink will not do savepoints periodically.");

	public static final ConfigOption<Duration> PERIODIC_SAVEPOINT_INTERVAL =
		ConfigOptions.key("state.periodic-savepoints.interval")
			.durationType()
			.noDefaultValue()
			.withDescription("The interval for the consecutive savepoints. " +
				"It should be bigger than checkpoint interval if set.");

	public static final ConfigOption<Integer> PERIODIC_SAVEPOINT_NUM = ConfigOptions
		.key("state.periodic-savepoints.num-retained")
		.defaultValue(1)
		.withDescription("The maximum number of periodic savepoints to retain." +
			" If periodic savepoint is disable, it is reset to 0 in runtime.");
}
