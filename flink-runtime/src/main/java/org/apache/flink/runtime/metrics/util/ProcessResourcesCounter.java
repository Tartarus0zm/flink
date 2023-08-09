package org.apache.flink.runtime.metrics.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import oshi.SystemInfo;
import oshi.software.os.OSProcess;
import oshi.software.os.OperatingSystem;

/**
 * Daemon thread probing process resources.
 */
public class ProcessResourcesCounter extends Thread {
	private static final Logger LOG = LoggerFactory.getLogger(ProcessResourcesCounter.class);
	private static final int CPU_PROBE_INTERVAL_MS = 150;
	private final SystemInfo systemInfo = new SystemInfo();
	private final OperatingSystem os = systemInfo.getOperatingSystem();
	private OSProcess process;
	private long probeIntervalMs;
	private double  cpuUsed;
	private volatile boolean running = true;
	public ProcessResourcesCounter(long probeIntervalMs) {
		this.process = os.getProcess(os.getProcessId());
		this.probeIntervalMs = probeIntervalMs;
	}

	private void updateProcessResources() {
		LOG.debug("Update process resources[pid: {},name:{}]", process.getProcessID(), process.getName());
		this.process.updateAttributes();
	}

	private void updateCPUUsed() {
		long lastKernelTime = process.getKernelTime();
		long lastUserTime = process.getUserTime();
		long lastUpTime = process.getUpTime();
		updateProcessResources();
		this.cpuUsed =
			process.getUpTime() > lastUpTime
			? (process.getUserTime() - lastUserTime + process.getKernelTime() - lastKernelTime) * 1.0D / (process.getUpTime() - lastUpTime)
			: (process.getUserTime() + process.getKernelTime()) * 1.0D / process.getUpTime();
	}


	public double getProcessCpuUsed() {
		return cpuUsed > 0.0D ? cpuUsed : 0.0D;
	}

	public long getProcessMemoryUsed() {
		return process.getResidentSetSize() > 0 ? process.getResidentSetSize() : 0;
	}

	public long getFDCount() { return process.getOpenFiles(); }

	public int getThreadCount() { return this.process.getThreadCount(); }

	public OSProcess getProcess() {
		return process;
	}

	@Override
	public void run() {
		try {
			while (running) {
				updateProcessResources();
				Thread.sleep(CPU_PROBE_INTERVAL_MS);
				updateCPUUsed();
				Thread.sleep(probeIntervalMs);
			}
		} catch (Exception e) {
			if (running) {
				LOG.warn("{} has failed", ProcessResourcesCounter.class.getSimpleName(), e);
			}
		}
	}

	public void shutdown() throws InterruptedException {
		running = false;
		interrupt();
		join();
	}
}
