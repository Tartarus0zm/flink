package org.apache.flink.runtime.scheduler;

import org.apache.flink.api.common.resources.CPUResource;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.util.JsonUtil;
import org.apache.flink.util.HttpUtil;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 *  Computes a physical slot ResourceProfile for a ExecutionSlotSharingGroup.
 */
public class SlotCPUSpecRetriever {

	private static final Logger LOG = LoggerFactory.getLogger(SlotCPUSpecRetriever.class);

	private int numSlotsPerTaskManager;
	private double defaultCpu;

	private String qingtengRunnerRestDomain;
	private String cluster;
	private String appName;

	Map<String, Double> taskIdAndSubIndexToCpu;

	public SlotCPUSpecRetriever(String qingtengRunnerRestDomain,
			String cluster,
			String appName,
			String envCpu,
			int numSlotsPerTaskManager) {
		this.qingtengRunnerRestDomain = checkNotNull(qingtengRunnerRestDomain);
		this.cluster = checkNotNull(cluster);
		this.appName = checkNotNull(appName);
		this.numSlotsPerTaskManager = numSlotsPerTaskManager;
		this.taskIdAndSubIndexToCpu = getTaskIdAndSubIndexToCpuMapping();
		this.defaultCpu = Double.parseDouble(checkNotNull(envCpu));
		checkArgument(defaultCpu > 0, "defaultCpu must be greater than 0");
	}

	private Map<String, Double> getTaskIdAndSubIndexToCpuMapping() {
		Map<String, Double> taskIdAndSubIndexToCpu = new HashMap<>();
		try {
			String result = HttpUtil.sendGet(qingtengRunnerRestDomain,
				"/appContainerCpuProfile?cluster=" + cluster + "&appName=" + appName);
			taskIdAndSubIndexToCpu = JsonUtil.parseTaskIdAndSubtaskIndexToCpuMapping(result);

			LOG.debug("Get taskId and subIndex to CPU mapping domain {} cluster {} appName {} result {}",
				qingtengRunnerRestDomain, cluster, appName, taskIdAndSubIndexToCpu);
		} catch (Exception e) {
			LOG.warn("Get taskId and subIndex to CPU mapping got Exception", e);
		}

		if (taskIdAndSubIndexToCpu.isEmpty()) {
			LOG.warn("taskId and subIndex to CPU mapping is empty.");
		}

		return taskIdAndSubIndexToCpu;
	}

	public ResourceProfile getPhysicalSlotResourceProfile(ExecutionSlotSharingGroup executionSlotSharingGroup) {
		double targetCpu = computeTargetCpu(executionSlotSharingGroup);

		targetCpu = Double.compare(targetCpu, defaultCpu) > 0 || targetCpu <= 0 ? defaultCpu : targetCpu;
		return ResourceProfile.fromResources(
			new CPUResource(targetCpu).divide(numSlotsPerTaskManager), 0);
	}

	private double computeTargetCpu(ExecutionSlotSharingGroup executionSlotSharingGroup) {
		ExecutionVertexID ev = executionSlotSharingGroup.getExecutionVertexIds().iterator().next();

		// The number of slot should not be changed
		if (ev == null ||
			taskIdAndSubIndexToCpu == null ||
			taskIdAndSubIndexToCpu.isEmpty() ||
			!taskIdAndSubIndexToCpu.containsKey("slot") ||
			taskIdAndSubIndexToCpu.get("slot").intValue() != numSlotsPerTaskManager) {
			return defaultCpu;
		}
		String taskIdAndSubIndex = ev.getJobVertexId().toString() + ":" + ev.getSubtaskIndex();

		// TODO: adapt to decimal cpu resource
		return new BigDecimal(taskIdAndSubIndexToCpu.getOrDefault(taskIdAndSubIndex, defaultCpu))
			.setScale(0, BigDecimal.ROUND_UP)
			.doubleValue();
	}
}
