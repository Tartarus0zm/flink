package org.apache.flink.client.deployment;

import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.io.DiscardingOutputFormat;
import org.apache.flink.client.deployment.executors.ExecutorUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.util.TestLogger;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests for the {@link ExecutorUtils#forecastNetworkMemorySizeForTaskManager(JobGraph, Configuration)}.
 */
public class NetworkBufferSizeForecastTest extends TestLogger {
	private ExecutionEnvironment env;

	@Before
	public void setupEnv() {
		env = ExecutionEnvironment.getExecutionEnvironment();
		env.setParallelism(3);
		env.getConfiguration().set(TaskManagerOptions.NETWORK_MEMORY_ADAPTIVE_ENABLED, true);
		env.getConfiguration().set(TaskManagerOptions.NUM_TASK_SLOTS, 2);
		env.getConfiguration().set(TaskManagerOptions.MEMORY_SEGMENT_SIZE, MemorySize.parse("1B"));
		env.generateSequence(1, 10)
				.setParallelism(1)
				.rebalance()
				.map(x -> x + 1)
				.setParallelism(2)
				.groupBy(x -> x / 3)
				.reduce((ReduceFunction<Long>) (value1, value2) -> value1 + value2)
				.output(new DiscardingOutputFormat<Long>())
				.setParallelism(3);
	}

	@Test
	public void testNetworkBufferSizeForecastWithTaskBalanceSchedulingStrategy() {
		env.getConfiguration().set(JobManagerOptions.SCHEDULING_STRATEGY, "task-balance");

		JobGraph jobGraph =
				ExecutorUtils.getJobGraph(env.createProgramPlan(), env.getConfiguration());
		MemorySize memorySize =
				ExecutorUtils.forecastNetworkMemorySizeForTaskManager(
						jobGraph, env.getConfiguration());
		Assert.assertEquals(memorySize.getBytes(), 164);
	}

	@Test
	public void testNetworkBufferSizeForecastWithLegacyStrategy() {
		env.getConfiguration().set(JobManagerOptions.SCHEDULING_STRATEGY, "legacy");
		JobGraph jobGraph =
				ExecutorUtils.getJobGraph(env.createProgramPlan(), env.getConfiguration());
		MemorySize memorySize2 =
				ExecutorUtils.forecastNetworkMemorySizeForTaskManager(
						jobGraph, env.getConfiguration());
		Assert.assertEquals(memorySize2.getBytes(), 192);
	}
}
