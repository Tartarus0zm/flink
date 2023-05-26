package org.apache.flink.runtime.metrics.utils;

import org.apache.flink.runtime.metrics.util.ProcessResourcesCounter;

import org.junit.Test;

import static org.junit.Assert.assertTrue;

/**
 * @author zhaobaozhu <zhaobaozhu@kuaishou.com>
 * Created on 2022-11-28
 */
public class ProcessResourcesCounterTest {
	@Test
	public void testGetProcessResources() {
		ProcessResourcesCounter processResourcesCounter = new ProcessResourcesCounter(100);
		double cpuUsed = processResourcesCounter.getProcessCpuUsed();
		double memoryUsed = processResourcesCounter.getProcessMemoryUsed();
		assertTrue("the process cpu used should greater than 0", cpuUsed > 0);
		assertTrue("the process memory used used should greater than 0", memoryUsed > 0);
	}

	@Test
	public void testUpdateProcessResources() throws InterruptedException {
		ProcessResourcesCounter processResourcesCounter = new ProcessResourcesCounter(500);
		processResourcesCounter.start();
		Thread.sleep(100);

		long cpuUserTime1 = processResourcesCounter.getProcess().getUserTime();
		processResourcesCounter.getProcessCpuUsed();
		long cpuUserTime2 = processResourcesCounter.getProcess().getUserTime();

		Thread.sleep(500);
		processResourcesCounter.getProcessCpuUsed();
		long cpuUserTime3 = processResourcesCounter.getProcess().getUserTime();

		assertTrue("the process cpu user time should remain unchanged until the update interval is reached",
			cpuUserTime1 == cpuUserTime2);
		assertTrue("The process cpu user time should be increased after meeting the update interval",
			cpuUserTime3 >= cpuUserTime2);
	}
}
