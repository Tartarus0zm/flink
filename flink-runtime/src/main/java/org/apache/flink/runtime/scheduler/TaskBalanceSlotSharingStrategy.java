package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.instance.SlotSharingGroupId;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationConstraintDesc;
import org.apache.flink.runtime.jobmanager.scheduler.CoLocationGroupDesc;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingExecutionVertex;
import org.apache.flink.runtime.scheduler.strategy.SchedulingResultPartition;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * This strategy tries to balance the number of tasks in the same SlotSharingGroup and reduce remote data exchanges.
 * Execution vertices, which are connected and belong to the same SlotSharingGroup, tend to be put in the same ExecutionSlotSharingGroup.
 * Co-location constraints will be respected.
 */
public class TaskBalanceSlotSharingStrategy implements SlotSharingStrategy {

	private final Map<ExecutionVertexID, ExecutionSlotSharingGroup> executionSlotSharingGroupMap;

	TaskBalanceSlotSharingStrategy(
		final SchedulingTopology topology,
		final Set<SlotSharingGroup> logicalSlotSharingGroups,
		final Set<CoLocationGroupDesc> coLocationGroups) {

		this.executionSlotSharingGroupMap = new ExecutionSlotSharingGroupBuilder(
			topology,
			logicalSlotSharingGroups,
			coLocationGroups).build();
	}

	@Override
	public ExecutionSlotSharingGroup getExecutionSlotSharingGroup(final ExecutionVertexID executionVertexId) {
		return executionSlotSharingGroupMap.get(executionVertexId);
	}

	@Override
	public Set<ExecutionSlotSharingGroup> getExecutionSlotSharingGroups() {
		return new HashSet<>(executionSlotSharingGroupMap.values());
	}

	private static class ExecutionSlotSharingGroupBuilder {
		private final SchedulingTopology topology;

		private final Map<JobVertexID, SlotSharingGroupId> slotSharingGroupMap;

		private final Map<JobVertexID, CoLocationGroupDesc> coLocationGroupMap;

		private final Map<ExecutionVertexID, ExecutionSlotSharingGroup> executionSlotSharingGroupMap;

		final Map<CoLocationConstraintDesc, ExecutionSlotSharingGroup> constraintToExecutionSlotSharingGroupMap;

		final Map<SlotSharingGroupId, Deque<ExecutionSlotSharingGroup>> executionSlotSharingGroups;

		private final Map<ExecutionSlotSharingGroup, Set<JobVertexID>> assignedJobVerticesForGroups;

		private final Map<SlotSharingGroupId, Integer> numExecutionSlotSharingGroups;

		private ExecutionSlotSharingGroupBuilder(
			final SchedulingTopology topology,
			final Set<SlotSharingGroup> logicalSlotSharingGroups,
			final Set<CoLocationGroupDesc> coLocationGroups) {

			this.topology = checkNotNull(topology);

			this.slotSharingGroupMap = new HashMap<>();
			for (SlotSharingGroup slotSharingGroup : logicalSlotSharingGroups) {
				for (JobVertexID jobVertexId : slotSharingGroup.getJobVertexIds()) {
					slotSharingGroupMap.put(jobVertexId, slotSharingGroup.getSlotSharingGroupId());
				}
			}

			this.coLocationGroupMap = new HashMap<>();
			for (CoLocationGroupDesc coLocationGroup : coLocationGroups) {
				for (JobVertexID jobVertexId : coLocationGroup.getVertices()) {
					coLocationGroupMap.put(jobVertexId, coLocationGroup);
				}
			}

			executionSlotSharingGroupMap = new HashMap<>();
			constraintToExecutionSlotSharingGroupMap = new HashMap<>();
			executionSlotSharingGroups = new HashMap<>();
			assignedJobVerticesForGroups = new IdentityHashMap<>();
			numExecutionSlotSharingGroups = new HashMap<>();
		}

		/**
		 * Build ExecutionSlotSharingGroups for all vertices in the topology.
		 * The ExecutionSlotSharingGroup of a vertex is determined in order below:
		 *
		 * <p>1. try finding an existing group of the corresponding co-location constraint.
		 *
		 * <p>2. create all new groups.
		 *
		 * <p>3. try finding an available group of its producer vertex if the producer is in the same slot sharing group.
		 *
		 * <p>4. try finding any available group.
		 *
		 */
		private Map<ExecutionVertexID, ExecutionSlotSharingGroup> build() {
			final LinkedHashMap<JobVertexID, List<SchedulingExecutionVertex>> allVertices = getExecutionVertices();

			// loop on job vertices so that an execution vertex will not be added into a group
			// if that group better fits another execution vertex
			for (List<SchedulingExecutionVertex> executionVertices : allVertices.values()) {

				List<SchedulingExecutionVertex> remaining = tryFindOptimalAvailableExecutionSlotSharingGroupFor(executionVertices);

				createNewExecutionSlotSharingGroup(remaining);

				findAvailableExecutionSlotSharingGroupFor(remaining);

				updateConstraintToExecutionSlotSharingGroupMap(executionVertices);
			}

			return executionSlotSharingGroupMap;
		}

		private LinkedHashMap<JobVertexID, List<SchedulingExecutionVertex>> getExecutionVertices() {
			final LinkedHashMap<JobVertexID, List<SchedulingExecutionVertex>> vertices = new LinkedHashMap<>();
			for (SchedulingExecutionVertex executionVertex : topology.getVertices()) {
				final List<SchedulingExecutionVertex> executionVertexGroup = vertices.computeIfAbsent(
					executionVertex.getId().getJobVertexId(),
					k -> new ArrayList<>());
				executionVertexGroup.add(executionVertex);
			}

			for (List<SchedulingExecutionVertex> executionVertexGroup : vertices.values()) {
				final SlotSharingGroupId slotSharingGroupId = getSlotSharingGroupId(executionVertexGroup.get(0).getId());
				int max = numExecutionSlotSharingGroups.computeIfAbsent(
					slotSharingGroupId,
					k -> Integer.MIN_VALUE);
				max = Math.max(max, executionVertexGroup.size());
				numExecutionSlotSharingGroups.put(slotSharingGroupId, max);
			}

			return vertices;
		}

		private ExecutionSlotSharingGroup tryFindAvailableCoLocatedExecutionSlotSharingGroupFor(
			final SchedulingExecutionVertex executionVertex) {

			final ExecutionVertexID executionVertexId = executionVertex.getId();
			final CoLocationGroupDesc coLocationGroup = coLocationGroupMap.get(executionVertexId.getJobVertexId());
			if (coLocationGroup != null) {
				final CoLocationConstraintDesc constraint = coLocationGroup.getLocationConstraint(
					executionVertexId.getSubtaskIndex());

				return constraintToExecutionSlotSharingGroupMap.get(constraint);
			} else {
				return null;
			}
		}

		private ExecutionSlotSharingGroup tryFindAvailableProducerExecutionSlotSharingGroupFor(
			final SchedulingExecutionVertex executionVertex) {

			final ExecutionVertexID executionVertexId = executionVertex.getId();

			for (SchedulingResultPartition partition : executionVertex.getConsumedResults()) {
				final ExecutionVertexID producerVertexId = partition.getProducer().getId();
				if (!inSameLogicalSlotSharingGroup(producerVertexId, executionVertexId)) {
					continue;
				}

				final ExecutionSlotSharingGroup producerGroup = executionSlotSharingGroupMap.get(producerVertexId);

				checkState(producerGroup != null);
				if (isGroupAvailableForVertex(producerGroup, executionVertexId) &&
					isMinNumTasksGroup(producerGroup, producerVertexId)) {
					return producerGroup;
				}
			}

			return null;
		}

		private boolean inSameLogicalSlotSharingGroup(
			final ExecutionVertexID executionVertexId1,
			final ExecutionVertexID executionVertexId2) {

			return Objects.equals(getSlotSharingGroupId(executionVertexId1), getSlotSharingGroupId(executionVertexId2));
		}

		private SlotSharingGroupId getSlotSharingGroupId(final ExecutionVertexID executionVertexId) {
			// slot sharing group of a vertex would never be null in production
			return checkNotNull(slotSharingGroupMap.get(executionVertexId.getJobVertexId()));
		}

		private boolean isGroupAvailableForVertex(
			final ExecutionSlotSharingGroup executionSlotSharingGroup,
			final ExecutionVertexID executionVertexId) {

			final Set<JobVertexID> assignedVertices = assignedJobVerticesForGroups.get(executionSlotSharingGroup);
			return assignedVertices == null || !assignedVertices.contains(executionVertexId.getJobVertexId());
		}

		private boolean isMinNumTasksGroup(
			final ExecutionSlotSharingGroup executionSlotSharingGroup,
			final ExecutionVertexID executionVertexId) {
			final SlotSharingGroupId slotSharingGroupId = getSlotSharingGroupId(executionVertexId);
			final Deque<ExecutionSlotSharingGroup> groups = executionSlotSharingGroups.get(slotSharingGroupId);

			boolean isMinNumTasksGroup = false;
			if (groups != null && groups.peekFirst() != null) {
				int min = groups.peekFirst().getExecutionVertexIds().size();
				isMinNumTasksGroup = executionSlotSharingGroup.getExecutionVertexIds().size() <= min;

				if (isMinNumTasksGroup) {
					groups.remove(executionSlotSharingGroup);
					groups.addLast(executionSlotSharingGroup);
				}
			}

			return isMinNumTasksGroup;
		}

		private void findAvailableExecutionSlotSharingGroupFor(
			final List<SchedulingExecutionVertex> executionVertices) {

			for (SchedulingExecutionVertex executionVertex : executionVertices) {

				final SlotSharingGroupId slotSharingGroupId = getSlotSharingGroupId(executionVertex.getId());
				final Deque<ExecutionSlotSharingGroup> groups = executionSlotSharingGroups.get(slotSharingGroupId);

				ExecutionSlotSharingGroup group = tryFindAvailableProducerExecutionSlotSharingGroupFor(executionVertex);

				if (group != null) {
					addVertexToExecutionSlotSharingGroup(executionVertex, group);
					continue;
				}

				int size = groups.size();
				for (int i = 0; i < size; i++) {
					ExecutionSlotSharingGroup executionSlotSharingGroup = groups.pollFirst();
					if (executionSlotSharingGroup != null &&
						isGroupAvailableForVertex(executionSlotSharingGroup, executionVertex.getId())) {
						groups.offerLast(executionSlotSharingGroup);
						addVertexToExecutionSlotSharingGroup(executionVertex, executionSlotSharingGroup);
						break;
					} else {
						groups.offerLast(executionSlotSharingGroup);
					}
				}
			}
		}

		private void addVertexToExecutionSlotSharingGroup(
			final SchedulingExecutionVertex vertex,
			final ExecutionSlotSharingGroup group) {

			group.addVertex(vertex.getId());
			executionSlotSharingGroupMap.put(vertex.getId(), group);
			assignedJobVerticesForGroups.computeIfAbsent(group, k -> new HashSet<>()).add(vertex.getId().getJobVertexId());
		}

		private void createNewExecutionSlotSharingGroup(
			final List<SchedulingExecutionVertex> executionVertices) {
			Iterator<SchedulingExecutionVertex> remaining = executionVertices.iterator();
			while (remaining.hasNext()) {
				SchedulingExecutionVertex executionVertex = remaining.next();
				final SlotSharingGroupId slotSharingGroupId = getSlotSharingGroupId(executionVertex.getId());
				int maxGroups = numExecutionSlotSharingGroups.get(slotSharingGroupId);
				final Deque<ExecutionSlotSharingGroup> groups = executionSlotSharingGroups.computeIfAbsent(
					slotSharingGroupId,
					k -> new ArrayDeque<>());
				int currentGroups = groups.size();

				if (currentGroups < maxGroups) {
					ExecutionSlotSharingGroup group = new ExecutionSlotSharingGroup();
					groups.offerLast(group);
					addVertexToExecutionSlotSharingGroup(executionVertex, group);
					remaining.remove();
				} else {
					break;
				}
			}
		}

		private List<SchedulingExecutionVertex> tryFindOptimalAvailableExecutionSlotSharingGroupFor(
			final List<SchedulingExecutionVertex> executionVertices) {

			final List<SchedulingExecutionVertex> remaining = new ArrayList<>();
			for (SchedulingExecutionVertex executionVertex : executionVertices) {
				ExecutionSlotSharingGroup group = tryFindAvailableCoLocatedExecutionSlotSharingGroupFor(executionVertex);

				if (group == null) {
					remaining.add(executionVertex);
				} else {
					addVertexToExecutionSlotSharingGroup(executionVertex, group);
				}
			}

			return remaining;
		}

		private void updateConstraintToExecutionSlotSharingGroupMap(
			final List<SchedulingExecutionVertex> executionVertices) {

			for (SchedulingExecutionVertex executionVertex : executionVertices) {
				final ExecutionVertexID executionVertexId = executionVertex.getId();
				final CoLocationGroupDesc coLocationGroup = coLocationGroupMap.get(executionVertexId.getJobVertexId());
				if (coLocationGroup != null) {
					final CoLocationConstraintDesc constraint = coLocationGroup.getLocationConstraint(
						executionVertexId.getSubtaskIndex());

					constraintToExecutionSlotSharingGroupMap.put(
						constraint,
						executionSlotSharingGroupMap.get(executionVertexId));
				}
			}
		}
	}
}
