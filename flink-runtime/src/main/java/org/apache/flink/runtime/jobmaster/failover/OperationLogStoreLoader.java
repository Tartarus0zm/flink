package org.apache.flink.runtime.jobmaster.failover;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;

public class OperationLogStoreLoader {
	public static OperationLogStore loadOperationLogStore(JobID jobID, Configuration configuration) {
		final String storeParam = configuration.getString(JobManagerOptions.OPERATION_LOG_STORE);
		switch (storeParam.toLowerCase()) {
			case "filesystem":
				return new FileSystemOperationLogStore(jobID, configuration);
			case "memory":
			case "dummy":
			default:
				throw new RuntimeException("Unsupported store type.");
		}
	}
}
