package org.apache.flink.runtime.executiongraph.metrics;

import org.apache.flink.metrics.Gauge;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;

import static org.apache.flink.util.Preconditions.checkNotNull;

public class DeployTimeGauge implements Gauge<Long> {
	public static final String METRIC_NAME = "deployTime";

	private final ExecutionGraph eg;

	public DeployTimeGauge(ExecutionGraph executionGraph) {
		this.eg = checkNotNull(executionGraph);
	}

	@Override
	public Long getValue() {
		return Math.max(0, eg.getJobDeployEnd() - eg.getJobDeployStart());
	}
}
