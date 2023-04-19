package org.apache.flink.runtime.rest.messages.job.upgrade;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.RequestBody;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Objects;

public final class VertexUpgradeRequestBody implements RequestBody {

	private static final String FIELD_NAME_SUBTASK_RANGE = "subTaskRange";
	private static final String FIELD_NAME_USER_HDFS_FILES = "userHdfsFiles";

	@JsonProperty(FIELD_NAME_SUBTASK_RANGE)
	public final String subTaskRange;

	@JsonProperty(FIELD_NAME_USER_HDFS_FILES)
	public final String userHdfsFiles;

	@JsonCreator
	public VertexUpgradeRequestBody(
		@JsonProperty(FIELD_NAME_SUBTASK_RANGE) String subTaskRange,
		@JsonProperty(FIELD_NAME_USER_HDFS_FILES) String userHdfsFiles) {
		this.subTaskRange = subTaskRange;
		this.userHdfsFiles = userHdfsFiles;
	}

	@Override
	public boolean equals(Object o) {
		if (this == o) {
			return true;
		}
		if (o == null || getClass() != o.getClass()) {
			return false;
		}
		VertexUpgradeRequestBody that = (VertexUpgradeRequestBody) o;
		return Objects.equals(subTaskRange, that.subTaskRange) &&
			Objects.equals(userHdfsFiles, that.userHdfsFiles);
	}

	@Override
	public int hashCode() {
		return Objects.hash(subTaskRange, userHdfsFiles);
	}

	@Override
	public String toString() {
		return "VertexUpgradeRequestBody{" +
			"subTaskRange='" + subTaskRange + '\'' +
			", userHdfsFiles=" + userHdfsFiles +
			'}';
	}
}
