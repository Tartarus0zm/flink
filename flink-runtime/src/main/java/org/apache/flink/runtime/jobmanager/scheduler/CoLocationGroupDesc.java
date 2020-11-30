package org.apache.flink.runtime.jobmanager.scheduler;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.util.AbstractID;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A read-only and light weight version of {@link CoLocationGroup}.
 */
public class CoLocationGroupDesc {

	private final AbstractID id;

	private final List<JobVertexID> vertices;

	private CoLocationGroupDesc(final AbstractID id, final List<JobVertexID> vertices) {
		this.id = checkNotNull(id);
		this.vertices = checkNotNull(vertices);
	}

	public AbstractID getId() {
		return id;
	}

	public List<JobVertexID> getVertices() {
		return Collections.unmodifiableList(vertices);
	}

	public CoLocationConstraintDesc getLocationConstraint(final int index) {
		return new CoLocationConstraintDesc(id, index);
	}

	public static CoLocationGroupDesc from(final CoLocationGroup group) {
		return new CoLocationGroupDesc(
			group.getId(),
			group.getVertices().stream().map(JobVertex::getID).collect(Collectors.toList()));
	}

	@VisibleForTesting
	public static CoLocationGroupDesc from(final JobVertexID ...ids) {
		return new CoLocationGroupDesc(new AbstractID(), Arrays.asList(ids));
	}
}
