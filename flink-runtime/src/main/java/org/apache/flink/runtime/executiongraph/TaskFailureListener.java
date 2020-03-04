package org.apache.flink.runtime.executiongraph;

public interface TaskFailureListener {
	/**
	 * Interface for observers that monitor the task's failure which is the root exception.
	 * @param execution
	 * @param error
	 */
	void taskFails(final Execution execution, final Throwable error);
}
