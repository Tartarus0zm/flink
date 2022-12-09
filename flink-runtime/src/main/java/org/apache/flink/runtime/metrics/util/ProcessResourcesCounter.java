package org.apache.flink.runtime.metrics.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import oshi.SystemInfo;
import oshi.software.os.OSProcess;
import oshi.software.os.OperatingSystem;

/**
 * @author zhaobaozhu <zhaobaozhu@kuaishou.com>
 * Created on 2022-11-21
 */
public class ProcessResourcesCounter extends Thread {
	private static final Logger LOG = LoggerFactory.getLogger(ProcessResourcesCounter.class);
	private final SystemInfo systemInfo = new SystemInfo();
	private final OperatingSystem os = systemInfo.getOperatingSystem();
	private OSProcess process;
	private long probeIntervalMs;
	private long lastUpTime;
	private long lastUserTime;
	private long lastKernelTime;
	private volatile boolean running = true;


	public ProcessResourcesCounter(long probeIntervalMs) {
		this.process = os.getProcess(os.getProcessId());
		this.lastUpTime = process.getUpTime();
		this.lastUserTime = process.getUserTime();
		this.lastKernelTime = process.getKernelTime();
		this.probeIntervalMs = probeIntervalMs;
	}

	private void updateProcessResources() {
		LOG.debug("Update process resources[pid: {},name:{}]", process.getProcessID(), process.getName());
		lastKernelTime = process.getKernelTime();
		lastUserTime = process.getUserTime();
		lastUpTime = process.getUpTime();
		this.process.updateAttributes();
	}

	public double getProcessCpuUsed() {
		double processCpuUsed;
		if (process.getUpTime() > lastUpTime) {
			processCpuUsed = (process.getUserTime() - lastUserTime + process.getKernelTime() - lastKernelTime)
				* 1.0D / (process.getUpTime() - lastUpTime);
		} else {
			processCpuUsed = (process.getUserTime() + process.getKernelTime()) * 1.0D / process.getUpTime();
		}
		return processCpuUsed > 0.0D ? processCpuUsed : 0.0D;
	}

	public long getProcessMemoryUsed() {
		return process.getResidentSetSize() > 0 ? process.getResidentSetSize() : 0;
	}

	public OSProcess getProcess() {
		return process;
	}

	@Override
	public void run() {
		try {
			while (running) {
				updateProcessResources();
				Thread.sleep(probeIntervalMs);
			}
		} catch (InterruptedException e) {
			if (running) {
				LOG.warn("{} has failed", ProcessResourcesCounter.class.getSimpleName(), e);
			}
		}
	}

}
