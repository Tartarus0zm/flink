package org.apache.flink.runtime.executionmanager;

import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;

import java.io.Serializable;

/**
 * Reported by kafka status.
 */
public class SourceStatus implements Serializable {
	private final long generateTime;
	private final ExecutionAttemptID executionAttemptID;

	// progress can be kafka timestamp or watermark.
	private final long progress;
	private final long speedSec;

	private final boolean limited;

	public SourceStatus(long generateTime, ExecutionAttemptID executionAttemptID, long progress, long speedSec,
						boolean limited) {
		this.generateTime = generateTime;
		this.executionAttemptID = executionAttemptID;
		this.progress = progress;
		this.speedSec = speedSec;
		this.limited = limited;
	}

	public long predictProgress(long targetTime) {
		return progress + speedSec * (targetTime - generateTime) / 1000;
	}

	public long getGenerateTime() {
		return generateTime;
	}

	public ExecutionAttemptID getExecutionAttemptID() {
		return executionAttemptID;
	}

	public long getProgress() {
		return progress;
	}

	public long getSpeedSec() {
		return speedSec;
	}

	public boolean isLimited() {
		return limited;
	}

	@Override
	public String toString() {
		return "SourceStatus{" +
			"generateTime=" + generateTime +
			", executionAttemptID=" + executionAttemptID +
			", progress=" + progress +
			", speedSec=" + speedSec +
			", limited=" + limited +
			'}';
	}
}
