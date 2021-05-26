package org.apache.flink.runtime.taskexecutor.rpc;

import org.apache.flink.runtime.io.network.ConnectionInfo;
import org.apache.flink.runtime.jobmaster.JobMasterGateway;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.taskexecutor.ConnectionReporter;

import java.util.concurrent.CompletableFuture;

public class RpcConnectionReporter implements ConnectionReporter {
	private JobMasterGateway jobMasterGateway;

	public RpcConnectionReporter(JobMasterGateway jobMasterGateway) {
		this.jobMasterGateway = jobMasterGateway;
	}

	@Override
	public CompletableFuture<Acknowledge> notifyConnectionChange(ConnectionInfo connectionInfo) {
		return jobMasterGateway.notifyConnectionChange(connectionInfo);
	}

	public void notifyJobMasterGatewayChanged(JobMasterGateway jobMasterGateway) {
		this.jobMasterGateway = jobMasterGateway;
	}
}
