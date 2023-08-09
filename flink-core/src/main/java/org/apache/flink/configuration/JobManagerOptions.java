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

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.annotation.docs.Documentation;
import org.apache.flink.configuration.description.Description;

import java.time.Duration;

import static org.apache.flink.configuration.ConfigOptions.key;
import static org.apache.flink.configuration.description.LinkElement.link;
import static org.apache.flink.configuration.description.TextElement.text;

/**
 * Configuration options for the JobManager.
 */
@PublicEvolving
public class JobManagerOptions {

	/**
	 * The config parameter defining the network address to connect to
	 * for communication with the job manager.
	 *
	 * <p>This value is only interpreted in setups where a single JobManager with static
	 * name or address exists (simple standalone setups, or container setups with dynamic
	 * service name resolution). It is not used in many high-availability setups, when a
	 * leader-election service (like ZooKeeper) is used to elect and discover the JobManager
	 * leader from potentially multiple standby JobManagers.
	 */
	@Documentation.Section({Documentation.Sections.COMMON_HOST_PORT, Documentation.Sections.ALL_JOB_MANAGER})
	public static final ConfigOption<String> ADDRESS =
		key("jobmanager.rpc.address")
		.noDefaultValue()
		.withDescription("The config parameter defining the network address to connect to" +
			" for communication with the job manager." +
			" This value is only interpreted in setups where a single JobManager with static" +
			" name or address exists (simple standalone setups, or container setups with dynamic" +
			" service name resolution). It is not used in many high-availability setups, when a" +
			" leader-election service (like ZooKeeper) is used to elect and discover the JobManager" +
			" leader from potentially multiple standby JobManagers.");

	/**
	 * The config parameter defining the network port to connect to
	 * for communication with the job manager.
	 *
	 * <p>Like {@link JobManagerOptions#ADDRESS}, this value is only interpreted in setups where
	 * a single JobManager with static name/address and port exists (simple standalone setups,
	 * or container setups with dynamic service name resolution).
	 * This config option is not used in many high-availability setups, when a
	 * leader-election service (like ZooKeeper) is used to elect and discover the JobManager
	 * leader from potentially multiple standby JobManagers.
	 */
	@Documentation.Section({Documentation.Sections.COMMON_HOST_PORT, Documentation.Sections.ALL_JOB_MANAGER})
	public static final ConfigOption<Integer> PORT =
		key("jobmanager.rpc.port")
		.defaultValue(6123)
		.withDescription("The config parameter defining the network port to connect to" +
			" for communication with the job manager." +
			" Like " + ADDRESS.key() + ", this value is only interpreted in setups where" +
			" a single JobManager with static name/address and port exists (simple standalone setups," +
			" or container setups with dynamic service name resolution)." +
			" This config option is not used in many high-availability setups, when a" +
			" leader-election service (like ZooKeeper) is used to elect and discover the JobManager" +
			" leader from potentially multiple standby JobManagers.");

	/**
	 * JVM heap size for the JobManager with memory size.
	 */
	@Documentation.Section(Documentation.Sections.ALL_JOB_MANAGER)
	public static final ConfigOption<String> JOB_MANAGER_HEAP_MEMORY =
		key("jobmanager.heap.size")
		.defaultValue("1024m")
		.withDescription("JVM heap size for the JobManager.");

	/**
	 * The cpu cores used by JobManager.
	 */
	@Documentation.Section(Documentation.Sections.ALL_JOB_MANAGER)
	public static final ConfigOption<Double> JOB_MANAGER_CPU_CORES =
		key("jobmanager.cpu.cores")
			.defaultValue(1.0D)
			.withDescription("The cores used by JobManager.");

	/**
	 * JVM heap size (in megabytes) for the JobManager.
	 * @deprecated use {@link #JOB_MANAGER_HEAP_MEMORY}
	 */
	@Deprecated
	public static final ConfigOption<Integer> JOB_MANAGER_HEAP_MEMORY_MB =
		key("jobmanager.heap.mb")
		.defaultValue(1024)
		.withDescription("JVM heap size (in megabytes) for the JobManager.");


	/**
	 * The maximum number of prior execution attempts kept in history.
	 */
	@Documentation.Section(Documentation.Sections.ALL_JOB_MANAGER)
	public static final ConfigOption<Integer> MAX_ATTEMPTS_HISTORY_SIZE =
		key("jobmanager.execution.attempts-history-size")
			.defaultValue(16)
			.withDeprecatedKeys("job-manager.max-attempts-history-size")
			.withDescription("The maximum number of prior execution attempts kept in history.");

	/**
	 * The maximum number of prior execution attempts kept in history.
	 */
	@Documentation.Section(Documentation.Sections.ALL_JOB_MANAGER)
	public static final ConfigOption<String> QINGTENG_TOKEN_INFO =
		key("jobmanager.qingteng.token-info")
			.noDefaultValue()
		.withDescription("Qingteng submit token and owners info for jobmanager.");

	/**
	 * This option specifies the failover strategy, i.e. how the job computation recovers from task failures.
	 *
	 * <p>The option "individual" is intentionally not included for its known limitations.
	 * It only works when all tasks are not connected, in which case the "region"
	 * failover strategy would also restart failed tasks individually.
	 * The new "region" strategy supersedes "individual" strategy and should always work.
	 */
	@Documentation.Section({Documentation.Sections.ALL_JOB_MANAGER, Documentation.Sections.EXPERT_FAULT_TOLERANCE})
	@Documentation.OverrideDefault("region")
	public static final ConfigOption<String> EXECUTION_FAILOVER_STRATEGY =
		key("jobmanager.execution.failover-strategy")
			.defaultValue("region")
			.withDescription(Description.builder()
				.text("This option specifies how the job computation recovers from task failures. " +
					"Accepted values are:")
				.list(
					text("'full': Restarts all tasks to recover the job."),
					text("'region': Restarts all tasks that could be affected by the task failure. " +
						"More details can be found %s.",
						link(
							"../dev/task_failure_recovery.html#restart-pipelined-region-failover-strategy",
							"here"))
				).build());

	/**
	 * The location where the JobManager stores the archives of completed jobs.
	 */
	@Documentation.Section(Documentation.Sections.ALL_JOB_MANAGER)
	public static final ConfigOption<String> ARCHIVE_DIR =
		key("jobmanager.archive.fs.dir")
			.noDefaultValue()
			.withDescription("Dictionary for JobManager to store the archives of completed jobs.");

	/**
	 * The job store cache size in bytes which is used to keep completed
	 * jobs in memory.
	 */
	@Documentation.Section(Documentation.Sections.ALL_JOB_MANAGER)
	public static final ConfigOption<Long> JOB_STORE_CACHE_SIZE =
		key("jobstore.cache-size")
		.defaultValue(50L * 1024L * 1024L)
		.withDescription("The job store cache size in bytes which is used to keep completed jobs in memory.");

	/**
	 * The time in seconds after which a completed job expires and is purged from the job store.
	 */
	@Documentation.Section(Documentation.Sections.ALL_JOB_MANAGER)
	public static final ConfigOption<Long> JOB_STORE_EXPIRATION_TIME =
		key("jobstore.expiration-time")
		.defaultValue(60L * 60L)
		.withDescription("The time in seconds after which a completed job expires and is purged from the job store.");

	/**
	 * The max number of completed jobs that can be kept in the job store.
	 */
	@Documentation.Section(Documentation.Sections.ALL_JOB_MANAGER)
	public static final ConfigOption<Integer> JOB_STORE_MAX_CAPACITY =
		key("jobstore.max-capacity")
			.defaultValue(Integer.MAX_VALUE)
			.withDescription("The max number of completed jobs that can be kept in the job store.");

	/**
	 * The timeout in milliseconds for requesting a slot from Slot Pool.
	 */
	@Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
	public static final ConfigOption<Long> SLOT_REQUEST_TIMEOUT =
		key("slot.request.timeout")
		.defaultValue(5L * 60L * 1000L)
		.withDescription("The timeout in milliseconds for requesting a slot from Slot Pool.");

	/**
	 * The timeout in milliseconds for a idle slot in Slot Pool.
	 */
	@Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
	public static final ConfigOption<Long> SLOT_IDLE_TIMEOUT =
		key("slot.idle.timeout")
			// default matches heartbeat.timeout so that sticky allocation is not lost on timeouts for local recovery
			.defaultValue(HeartbeatManagerOptions.HEARTBEAT_TIMEOUT.defaultValue())
			.withDescription("The timeout in milliseconds for a idle slot in Slot Pool.");
	/**
	 * Config parameter determining the scheduler implementation.
	 */
	@Documentation.ExcludeFromDocumentation("SchedulerNG is still in development.")
	public static final ConfigOption<String> SCHEDULER =
		key("jobmanager.scheduler")
			.stringType()
			.defaultValue("ng")
			.withDescription(Description.builder()
				.text("Determines which scheduler implementation is used to schedule tasks. Accepted values are:")
				.list(
					text("'legacy': legacy scheduler"),
					text("'ng': new generation scheduler"))
				.build());
	/**
	 * Config parameter determining the scheduling strategy.
	 */
	@Documentation.ExcludeFromDocumentation("User normally should not be expected to change this config.")
	public static final ConfigOption<String> SCHEDULING_STRATEGY =
		key("jobmanager.scheduler.scheduling-strategy")
			.stringType()
			.defaultValue("task-balance")
			.withDescription(Description.builder()
				.text("Determines which scheduling strategy is used to schedule tasks. Accepted values are:")
				.list(
					text("'legacy': legacy scheduling strategy, which is eager scheduling for streaming jobs " +
						"and lazy from sources scheduling for batch jobs"),
					text("'task-balance': evenly spread out tasks scheduling"))
				.build());

	/**
	 * Config parameter controlling whether partitions should already be released during the job execution.
	 */
	@Documentation.ExcludeFromDocumentation("User normally should not be expected to deactivate this feature. " +
		"We aim at removing this flag eventually.")
	public static final ConfigOption<Boolean> PARTITION_RELEASE_DURING_JOB_EXECUTION =
		key("jobmanager.partition.release-during-job-execution")
			.defaultValue(true)
			.withDescription("Controls whether partitions should already be released during the job execution.");

	public static final ConfigOption<Long> JOB_RECONCILE_TIMEOUT =
		key("jobmanager.failover.reconcile-timeout.sec")
		.defaultValue(60L)
		.withDescription("The timeout for job master to reconcile with task executors " +
			"for recovering the execution states in second. Default value is 60 seconds.");

	public static final ConfigOption<String> OPERATION_LOG_STORE =
		key("jobmanager.failover.operation-log-store")
		.defaultValue("none")
		.withDescription("The operation log store type for job master failover. To enable jobmaster failover," +
			" set it to filesystem. Default value is none.");

	public static final ConfigOption<Long> OPERATION_LOG_FLUSH_INTERVAL =
		key("jobmanager.failover.operation-log-flush-interval")
		.defaultValue(3000L)
		.withDescription("The operation log store flush interval in ms. Default value is 3000 milliseconds.");

	public static final ConfigOption<Long> CANCEL_AFTER_SYNC_SAVEPOINT_FINISH_TIMEOUT =
		key("jobmanager.cancel-after-synSavepoint.timeout")
			.defaultValue(10000L)
			.withDescription("The timeout to cancel job forcefully after syncSavepoint finished.");

	// Only config realtime jobs currently.
	public static final ConfigOption<String> EXCEPTION_SENDER_TOPIC =
		key("jobmanager.exception.sender.topic")
			.noDefaultValue()
			.withDescription("The kafka topic to send when the job or the checkpoint encounter exceptions.");

	// Only config realtime jobs currently.
	public static final ConfigOption<String> EXCEPTION_SENDER_BOOTSTRAP_SERVERS =
		key("jobmanager.exception.sender.bootstrap-servers")
			.noDefaultValue()
			.withDescription("The kafka bootstrapServers to send when the job or the checkpoint encounter exceptions.");

	// ---------------------------------------------------------------------------------------------
	public static final ConfigOption<Duration> REDUNDANT_TASKMANAGERS_WAITING_TIME =
		key("jobmanager.scheduler.rescaling.redundant-taskmanagers-waiting-time")
			.durationType()
			.defaultValue(Duration.ofSeconds(30))
			.withDescription(
				"The time to wait redundant taskmanagers' allocation in rescaling.");

	public static final ConfigOption<Boolean> STOP_WITH_SAVEPOINT_IN_RESCALING =
		key("jobmanager.scheduler.rescaling.stop-with-savepoint")
			.booleanType()
			.defaultValue(false)
			.withDescription("Whether to stop with savepoint in rescaling.");

	public static final ConfigOption<Boolean> ENSURE_REDUNDANT_TASKMANAGERS_SATISFIED =
			key("jobmanager.scheduler.rescaling.ensure-redundant-taskmanagers-satisfied")
				.booleanType()
				.defaultValue(false)
				.withDescription(
							"Whether to abort rescaling when failed to allocate resource in advance.");

	public static final ConfigOption<Boolean> CHANGE_SOURCE_PARALLELISM_IN_RESCALING =
		key("jobmanager.scheduler.rescaling.change-source-parallelism")
			.booleanType()
			.defaultValue(false)
			.withDescription("Whether to change source parallelism in rescaling.");

	private JobManagerOptions() {
		throw new IllegalAccessError();
	}
}
