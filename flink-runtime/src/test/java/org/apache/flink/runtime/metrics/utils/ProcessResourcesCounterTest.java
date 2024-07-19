package org.apache.flink.runtime.metrics.utils;

import org.apache.flink.runtime.metrics.util.ProcessResourcesCounter;

import org.junit.Ignore;
import org.junit.Test;

import static org.junit.Assert.assertTrue;

/**
 * @author zhaobaozhu <zhaobaozhu@kuaishou.com>
 * Created on 2022-11-28
 */
public class ProcessResourcesCounterTest {
	@Test
	@Ignore
	public void testGetProcessResources() throws InterruptedException {
		ProcessResourcesCounter processResourcesCounter = new ProcessResourcesCounter(100);
		processResourcesCounter.start();
		try {
			Thread.sleep(200);
			double cpuUsed = processResourcesCounter.getProcessCpuUsed();
			double memoryUsed = processResourcesCounter.getProcessMemoryUsed();
			assertTrue("the process cpu used should greater than 0", cpuUsed > 0);
			assertTrue("the process memory used used should greater than 0", memoryUsed > 0);
		} finally {
			processResourcesCounter.shutdown();
		}
	}

	@Test
	public void testUpdateProcessResources() throws InterruptedException {
		ProcessResourcesCounter processResourcesCounter = new ProcessResourcesCounter(500);
		processResourcesCounter.start();
		try {
			Thread.sleep(200);

			long upTime1 = processResourcesCounter.getProcess().getUpTime();
			processResourcesCounter.getProcessCpuUsed();
			long upTime2 = processResourcesCounter.getProcess().getUpTime();

			Thread.sleep(500);
			processResourcesCounter.getProcessCpuUsed();
			long upTime3 = processResourcesCounter.getProcess().getUpTime();

			assertTrue(
				"the process up time should remain unchanged until the update interval is reached",
				upTime1 == upTime2);
			assertTrue(
				"The process up time should be increased after meeting the update interval",
				upTime3 > upTime2);
		} finally {
			processResourcesCounter.shutdown();
		}
	}
}
