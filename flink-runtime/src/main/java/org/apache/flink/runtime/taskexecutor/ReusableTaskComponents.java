package org.apache.flink.runtime.taskexecutor;

import org.apache.flink.runtime.execution.librarycache.BlobLibraryCacheManager;
import org.apache.flink.runtime.jobmaster.JobMasterGateway;
import org.apache.flink.runtime.taskexecutor.rpc.RpcCheckpointResponder;
import org.apache.flink.runtime.taskexecutor.rpc.RpcConnectionReporter;
import org.apache.flink.runtime.taskexecutor.rpc.RpcGlobalAggregateManager;
import org.apache.flink.runtime.taskexecutor.rpc.RpcPartitionStateChecker;
import org.apache.flink.runtime.taskexecutor.rpc.RpcResultPartitionConsumableNotifier;

import javax.annotation.Nonnull;

public class ReusableTaskComponents {
	private final TaskExecutor.TaskManagerActionsImpl taskManagerActions;
	private final RpcCheckpointResponder checkpointResponder;
	private final BlobLibraryCacheManager libraryCacheManager;
	private final RpcResultPartitionConsumableNotifier resultPartitionConsumableNotifier;
	private final RpcPartitionStateChecker partitionStateChecker;
	private final RpcGlobalAggregateManager globalAggregateManager;
	private final RpcConnectionReporter connectionReporter;

	public ReusableTaskComponents(@Nonnull final TaskExecutor.TaskManagerActionsImpl taskManagerActions,
								  @Nonnull final RpcCheckpointResponder checkpointResponder,
								  @Nonnull final BlobLibraryCacheManager libraryCacheManager,
								  @Nonnull final RpcResultPartitionConsumableNotifier resultPartitionConsumableNotifier,
								  @Nonnull final RpcPartitionStateChecker partitionStateChecker,
								  @Nonnull final RpcGlobalAggregateManager globalAggregateManager,
								  @Nonnull final RpcConnectionReporter connectionReporter) {
		this.taskManagerActions = taskManagerActions;
		this.checkpointResponder = checkpointResponder;
		this.libraryCacheManager = libraryCacheManager;
		this.resultPartitionConsumableNotifier = resultPartitionConsumableNotifier;
		this.partitionStateChecker = partitionStateChecker;
		this.globalAggregateManager = globalAggregateManager;
		this.connectionReporter = connectionReporter;
	}

	public TaskExecutor.TaskManagerActionsImpl getTaskManagerActions() {
		return taskManagerActions;
	}

	public RpcCheckpointResponder getCheckpointResponder() {
		return checkpointResponder;
	}

	public BlobLibraryCacheManager getLibraryCacheManager() {
		return libraryCacheManager;
	}

	public RpcResultPartitionConsumableNotifier getResultPartitionConsumableNotifier() {
		return resultPartitionConsumableNotifier;
	}

	public RpcPartitionStateChecker getPartitionStateChecker() {
		return partitionStateChecker;
	}

	public RpcGlobalAggregateManager getGlobalAggregateManager() {
		return globalAggregateManager;
	}

	public RpcConnectionReporter getConnectionReporter() {
		return connectionReporter;
	}

	void updateJobMasterGateway(final JobMasterGateway jobMasterGateway) {
		taskManagerActions.notifyJobMasterGatewayChanged(jobMasterGateway);
		checkpointResponder.notifyCheckpointCoordinatorGatewayChanged(jobMasterGateway);
		resultPartitionConsumableNotifier.notifyJobMasterGatewayChanged(jobMasterGateway);
		partitionStateChecker.notifyJobMasterGatewayChanged(jobMasterGateway);
		globalAggregateManager.notifyJobMasterGatewayChanged(jobMasterGateway);
		connectionReporter.notifyJobMasterGatewayChanged(jobMasterGateway);
	}
}
