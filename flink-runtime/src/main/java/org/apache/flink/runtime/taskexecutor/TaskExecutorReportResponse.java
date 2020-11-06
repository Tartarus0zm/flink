package org.apache.flink.runtime.taskexecutor;

import java.io.Serializable;
import java.util.List;

public abstract class TaskExecutorReportResponse implements Serializable {
	private static final long serialVersionUID = 1L;

	public static class Success extends TaskExecutorReportResponse {
		private static final long serialVersionUID = 1L;

		private final List<Integer> rejectedIndexes;

		public Success(List<Integer> rejectedIndexes) {
			this.rejectedIndexes = rejectedIndexes;
		}

		public List<Integer> getRejectedIndexes() {
			return rejectedIndexes;
		}

		@Override
		public String toString() {
			return "Success{" +
				"rejectedIndexes=" + rejectedIndexes +
				'}';
		}
	}

	public static class Decline extends TaskExecutorReportResponse {
		private static final long serialVersionUID = 1L;

		private final String reason;

		public Decline(String reason) {
			this.reason = reason;
		}

		public String getReason() {
			return reason;
		}

		@Override
		public String toString() {
			return "Decline{" +
				"reason='" + reason + '\'' +
				'}';
		}
	}
}
