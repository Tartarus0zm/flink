package org.apache.flink.runtime.dispatcher;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.blob.BlobWriter;
import org.apache.flink.runtime.executiongraph.JobInformation;
import org.apache.flink.runtime.executiongraph.TaskInformation;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmanager.JobGraphStore;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.util.StrUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.net.URL;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * Wrap the main jobGraph and the jobGraphs to upgrade.
 */
public class JobUpgradeInfo implements Serializable {
	private static final Logger LOG = LoggerFactory.getLogger(JobUpgradeInfo.class);

	private final JobGraphStore jobGraphStore;
	private final BlobWriter blobWriter;

	private final Map<String, JobGraph> userJarAndJobGraph = new HashMap<>();
	private final Map<String, Map<JobVertexID, BitSet>> userJarRange = new HashMap<>();

	public JobUpgradeInfo(JobGraphStore jobGraphStore, BlobWriter blobWriter, JobGraph jobGraph) throws IOException {
		this.jobGraphStore = jobGraphStore;
		this.blobWriter = blobWriter;
		if (jobGraph.getJobGraphsToUpgrade().isEmpty()) {
			addNewJarJob(jobGraph, getAllSubtaskRange(jobGraph));
		} else {
			this.userJarAndJobGraph.putAll(jobGraph.getJobGraphsToUpgrade());
			this.userJarRange.putAll(jobGraph.getLatestUserJarRange());
		}
	}

	private Map<JobVertexID, BitSet> getAllSubtaskRange(JobGraph jobGraph) {
		Map<JobVertexID, Tuple2<Integer, Integer>> subtaskRange = new HashMap<>();
		jobGraph.getVertices()
			.forEach(jobVertex -> subtaskRange.put(jobVertex.getID(), Tuple2.of(0, jobVertex.getParallelism())));
		return generateUserJarRange(jobGraph, subtaskRange);
	}

	private void addNewJarJob(JobGraph jobGraph, Map<JobVertexID, BitSet> range) {
		String userJarFileName = jobGraph.getUserJarFileName();
		userJarRange.put(userJarFileName, range);
		userJarAndJobGraph.put(userJarFileName, jobGraph);
		jobGraph.setLatestUserJarRange(userJarRange);
	}

	private Map<JobVertexID, BitSet> generateUserJarRange(JobGraph jobGraph,
														  Map<JobVertexID, Tuple2<Integer, Integer>> subtaskRange) {
		Map<JobVertexID, BitSet> range = new HashMap<>();
		for (Map.Entry<JobVertexID, Tuple2<Integer, Integer>> entry: subtaskRange.entrySet()) {
			JobVertexID jobVertexID = entry.getKey();
			Tuple2<Integer, Integer> subtasks = entry.getValue();

			int parallelism = jobGraph.findVertexByID(jobVertexID).getParallelism();
			if (parallelism > 0 && subtasks.f1 > subtasks.f0) {
				BitSet bitSet = new BitSet(parallelism);
				bitSet.set(subtasks.f0, subtasks.f1);
				range.put(jobVertexID, bitSet);
			} else {
				LOG.warn("Skip to generate the userJar range for jobVertex {}. " +
					"The parallelism is {}, range is {}", jobVertexID, parallelism, range);
			}
		}

		return range;
	}

	public void update(JobGraph jobGraph) throws Exception {
		Map<JobVertexID, Tuple2<Integer, Integer>> newSubtaskRange = jobGraph.getJobVertexSubtasksToUpgrade();
		String newUserJar = jobGraph.getUserJarFileName();

		// Remove from other userJar ranges.
		for (Iterator<Map.Entry<String, Map<JobVertexID, BitSet>>> it = userJarRange.entrySet().iterator(); it.hasNext();) {
			Map.Entry<String, Map<JobVertexID, BitSet>> entry = it.next();
			String existUserJar = entry.getKey();
			Map<JobVertexID, BitSet> jobVertexSubtasks = entry.getValue();

			if (!newUserJar.equals(existUserJar)) {
				remove(newUserJar, jobVertexSubtasks, newSubtaskRange);
			}
		}

		// Add or update userJar range.
		if (userJarAndJobGraph.containsKey(newUserJar)) {
			add(newUserJar, userJarRange.get(newUserJar), newSubtaskRange);
			// Reset to the existing one.
			jobGraph.setJobID(userJarAndJobGraph.get(newUserJar).getJobID());
		} else {
			// Reset it for storing in zk later.
			jobGraph.setJobID(new JobID());
			addNewJarJob(jobGraph, generateUserJarRange(jobGraph, newSubtaskRange));
		}

		updateJobAndTaskInfoOrBlobKey(jobGraph);

		jobGraph.setLatestUserJarRange(userJarRange);
		LOG.info("Job {}({})'s latest user jar range info is {}.", jobGraph.getName(), jobGraph.getJobID(),
			jobGraph.getLatestUserJarRangeStr());

		cleanUnUsedJobGraphs();

		// Persist to take effect through failover.
		jobGraphStore.putJobGraph(jobGraph);
	}

	private void add(String newUserJar, Map<JobVertexID, BitSet> jobVertexSubtasks,
					 Map<JobVertexID, Tuple2<Integer, Integer>> newSubtaskRange) {
		for (Map.Entry<JobVertexID, Tuple2<Integer, Integer>> entry: newSubtaskRange.entrySet()) {
			JobVertexID jobVertexID = entry.getKey();
			Tuple2<Integer, Integer> range = entry.getValue();

			BitSet bitSet = jobVertexSubtasks.getOrDefault(jobVertexID, new BitSet());
			bitSet.set(range.f0, range.f1);
			jobVertexSubtasks.put(jobVertexID, bitSet);

			LOG.debug("After adding {} to {}, the subtask range is {}",
				newUserJar, jobVertexID, StrUtil.getReadableStr(bitSet));
		}
	}

	private void remove(String newUserJar, Map<JobVertexID, BitSet> jobVertexSubtasks,
						Map<JobVertexID, Tuple2<Integer, Integer>> subtaskRangeToRemove) {
		for (Map.Entry<JobVertexID, Tuple2<Integer, Integer>> entry: subtaskRangeToRemove.entrySet()) {
			JobVertexID jobVertexID = entry.getKey();
			Tuple2<Integer, Integer> range = entry.getValue();

			if (jobVertexSubtasks.containsKey(jobVertexID)) {
				BitSet bitSet = jobVertexSubtasks.get(jobVertexID);
				bitSet.clear(range.f0, range.f1);
				LOG.debug("After removing {} from {}, the subtask range is {}",
					newUserJar, jobVertexID, StrUtil.getReadableStr(bitSet));
				if (bitSet.cardinality() == 0) {
					jobVertexSubtasks.remove(jobVertexID);
				}
			}
		}
	}

	private void cleanUnUsedJobGraphs() {
		for (Iterator<Map.Entry<String, Map<JobVertexID, BitSet>>> it = userJarRange.entrySet().iterator(); it.hasNext();) {
			Map.Entry<String, Map<JobVertexID, BitSet>> entry = it.next();
			String userJar = entry.getKey();
			if (entry.getValue().isEmpty()) {
				JobID jobID = userJarAndJobGraph.get(userJar).getJobID();
				userJarAndJobGraph.remove(userJar);

				it.remove();
				try {
					jobGraphStore.removeJobGraph(jobID);
				} catch (Exception e) {
					LOG.warn("Fail to remove jobGraph {} in zk.", jobID);
				}
			}
		}
	}

	private void updateJobAndTaskInfoOrBlobKey(JobGraph jobGraph) throws IOException {
		JobID jobID = jobGraph.getTargetJobIdToUpgrade() != null ? jobGraph.getTargetJobIdToUpgrade() : jobGraph.getJobID();
		String jobName = jobGraph.getName();

		if (jobGraph.getJobInformationOrBlobKey() == null) {
			Collection<URL> classpaths = Collections.emptyList().equals(jobGraph.getClasspaths())
				? new ArrayList<>() : jobGraph.getClasspaths();
			final JobInformation jobInformation = new JobInformation(
				jobID,
				jobName,
				jobGraph.getSerializedExecutionConfig(),
				jobGraph.getJobConfiguration(),
				jobGraph.getUserJarBlobKeys(),
				classpaths);
			jobGraph.setJobInformationOrBlobKey(
				BlobWriter.serializeAndTryOffload(jobInformation, jobInformation.getJobId(), blobWriter));
			LOG.info("Set jobInformationOrBlobKey for job {}({}), userJar {}.",
				jobName, jobID, jobGraph.getUserJarFileName());
		}

		for (JobVertexID jobVertexID: jobGraph.getJobVertexSubtasksToUpgrade().keySet()) {
			if (jobGraph.getJobVertexTaskInformationOrBlobKey(jobVertexID) == null) {
				JobVertex jobVertex = jobGraph.findVertexByID(jobVertexID);

				int parallelism = jobVertex.getParallelism() > 0 ? jobVertex.getParallelism() : 1;
				int maxParallelism = jobVertex.getMaxParallelism() != -1
					? jobVertex.getMaxParallelism()
					: KeyGroupRangeAssignment.computeDefaultMaxParallelism(parallelism);

				jobGraph.addJobVertexTaskInformationOrBlobKey(jobVertexID,
					BlobWriter.serializeAndTryOffload(
						new TaskInformation(
							jobVertex.getID(),
							jobVertex.getName(),
							parallelism,
							maxParallelism,
							jobVertex.getInvokableClassName(),
							jobVertex.getConfiguration()),
						jobGraph.getTargetJobIdToUpgrade(),
						blobWriter));
				LOG.info("Set taskInformationOrBlobKey for job {}({}), task {}", jobName, jobID, jobVertex.getName());
			}
		}
	}

	public Map<String, Map<JobVertexID, BitSet>> getUserJarRange() {
		return userJarRange;
	}
}
