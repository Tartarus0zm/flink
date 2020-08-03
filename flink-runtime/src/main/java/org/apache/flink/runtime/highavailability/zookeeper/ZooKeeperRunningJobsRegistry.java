/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.highavailability.zookeeper;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.runtime.highavailability.RunningJobsRegistry;

import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.Charset;
import java.util.Arrays;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A zookeeper based registry for running jobs, highly available.
 */
public class ZooKeeperRunningJobsRegistry implements RunningJobsRegistry {

	private static final Logger LOG = LoggerFactory.getLogger(ZooKeeperRunningJobsRegistry.class);

	private static final Charset ENCODING = Charset.forName("utf-8");

	/** The ZooKeeper client to use. */
	private final CuratorFramework client;

	private final String runningJobPath;

	private final String runningJobCheckpointSchedulerPath;

	public ZooKeeperRunningJobsRegistry(final CuratorFramework client, final Configuration configuration) {
		this.client = checkNotNull(client, "client");
		this.runningJobPath = configuration.getString(HighAvailabilityOptions.ZOOKEEPER_RUNNING_JOB_REGISTRY_PATH);
		this.runningJobCheckpointSchedulerPath = configuration.getString(
			HighAvailabilityOptions.ZOOKEEPER_RUNNING_JOB_CHECKPOINT_SCHEDULER_PATH);
	}

	@Override
	public void setJobRunning(JobID jobID) throws IOException {
		checkNotNull(jobID);

		try {
			writeStringToZooKeeper(jobID, runningJobPath, JobSchedulingStatus.RUNNING.name());
		}
		catch (Exception e) {
			throw new IOException("Failed to set RUNNING state in ZooKeeper for job " + jobID, e);
		}
	}

	@Override
	public void setJobFinished(JobID jobID) throws IOException {
		checkNotNull(jobID);

		try {
			writeStringToZooKeeper(jobID, runningJobPath, JobSchedulingStatus.DONE.name());
		}
		catch (Exception e) {
			throw new IOException("Failed to set DONE state in ZooKeeper for job " + jobID, e);
		}
	}

	@Override
	public JobSchedulingStatus getJobSchedulingStatus(JobID jobID) throws IOException {
		checkNotNull(jobID);

		try {
			final String zkPath = createZkPath(runningJobPath, jobID);
			final Stat stat = client.checkExists().forPath(zkPath);
			if (stat != null) {
				// found some data, try to parse it
				final byte[] data = client.getData().forPath(zkPath);
				if (data != null) {
					try {
						final String name = new String(data, ENCODING);
						return JobSchedulingStatus.valueOf(name);
					}
					catch (IllegalArgumentException e) {
						throw new IOException("Found corrupt data in ZooKeeper: " +
								Arrays.toString(data) + " is no valid job status");
					}
				}
			}

			// nothing found, yet, must be in status 'PENDING'
			return JobSchedulingStatus.PENDING;
		}
		catch (Exception e) {
			throw new IOException("Get finished state from zk fail for job " + jobID.toString(), e);
		}
	}

	@Override
	public void configureJobCheckpointScheduler(JobID jobID, boolean enable) throws IOException {
		checkNotNull(jobID);

		try {
			writeStringToZooKeeper(jobID, runningJobCheckpointSchedulerPath, String.valueOf(enable));
		}
		catch (Exception e) {
			throw new IOException("Failed to set checkpoint scheduler status in ZooKeeper for job " + jobID, e);
		}
	}

	@Override
	public boolean isJobCheckpointSchedulerEnabled(JobID jobID) {
		checkNotNull(jobID);

		try {
			final String zkPath = createZkPath(runningJobCheckpointSchedulerPath, jobID);
			final Stat stat = client.checkExists().forPath(zkPath);
			if (stat != null) {
				// found some data, try to parse it
				final byte[] data = client.getData().forPath(zkPath);
				if (data != null) {
					return Boolean.valueOf(new String(data, ENCODING));
				}
			}

			// nothing found, assume checkpoint scheduler is enabled
			return true;
		}
		catch (Exception e) {
			// assume checkpoint scheduler is disabled in case the job recovers from a very early state
			LOG.warn("Get checkpoint scheduler status from zk failed for job {}", jobID.toString(), e);
			return false;
		}
	}

	@Override
	public void clearJob(JobID jobID) throws IOException {
		checkNotNull(jobID);

		try {
			final String zkPath = createZkPath(runningJobPath, jobID);
			deleteZKPath(zkPath);

			final String zkJobCheckpointSchedulerPath = createZkPath(runningJobCheckpointSchedulerPath, jobID);
			deleteZKPath(zkJobCheckpointSchedulerPath);
		}
		catch (Exception e) {
			throw new IOException("Failed to clear job state from ZooKeeper for job " + jobID, e);
		}
	}

	private String createZkPath(String pathPrefix, JobID jobID) {
		return pathPrefix + jobID.toString();
	}

	private void deleteZKPath(String zkPath) throws Exception {
		this.client.newNamespaceAwareEnsurePath(zkPath).ensure(client.getZookeeperClient());
		this.client.delete().forPath(zkPath);
	}

	private void writeStringToZooKeeper(JobID jobID, String path, String content) throws Exception {
		final String zkPath = createZkPath(path, jobID);
		this.client.newNamespaceAwareEnsurePath(zkPath).ensure(client.getZookeeperClient());
		this.client.setData().forPath(zkPath, content.getBytes(ENCODING));
	}
}
