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

package org.apache.flink.yarn;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.configuration.ResourceManagerOptions;
import org.apache.flink.runtime.clusterframework.ApplicationStatus;
import org.apache.flink.runtime.clusterframework.BootstrapTools;
import org.apache.flink.runtime.clusterframework.ContaineredTaskManagerParameters;
import org.apache.flink.runtime.clusterframework.TaskExecutorProcessUtils;
import org.apache.flink.runtime.clusterframework.types.BlackNode;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.entrypoint.ClusterInformation;
import org.apache.flink.runtime.heartbeat.HeartbeatServices;
import org.apache.flink.runtime.highavailability.HighAvailabilityServices;
import org.apache.flink.runtime.metrics.groups.ResourceManagerMetricGroup;
import org.apache.flink.runtime.resourcemanager.ActiveResourceManager;
import org.apache.flink.runtime.resourcemanager.JobLeaderIdService;
import org.apache.flink.runtime.resourcemanager.ResourceManager;
import org.apache.flink.runtime.resourcemanager.exceptions.ResourceManagerException;
import org.apache.flink.runtime.resourcemanager.slotmanager.SlotManager;
import org.apache.flink.runtime.rpc.FatalErrorHandler;
import org.apache.flink.runtime.rpc.RpcService;
import org.apache.flink.runtime.webmonitor.history.HistoryServerUtils;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FileUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.Preconditions;
import org.apache.flink.yarn.configuration.YarnConfigOptions;
import org.apache.flink.yarn.entrypoint.YarnJobClusterEntrypoint;

import org.apache.hadoop.yarn.api.ApplicationConstants;
import org.apache.hadoop.yarn.api.protocolrecords.RegisterApplicationMasterResponse;
import org.apache.hadoop.yarn.api.records.Container;
import org.apache.hadoop.yarn.api.records.ContainerId;
import org.apache.hadoop.yarn.api.records.ContainerLaunchContext;
import org.apache.hadoop.yarn.api.records.ContainerStatus;
import org.apache.hadoop.yarn.api.records.FinalApplicationStatus;
import org.apache.hadoop.yarn.api.records.NodeReport;
import org.apache.hadoop.yarn.api.records.Priority;
import org.apache.hadoop.yarn.api.records.Resource;
import org.apache.hadoop.yarn.api.records.ResourceRequest;
import org.apache.hadoop.yarn.client.api.AMRMClient;
import org.apache.hadoop.yarn.client.api.async.AMRMClientAsync;
import org.apache.hadoop.yarn.client.api.async.NMClientAsync;
import org.apache.hadoop.yarn.conf.YarnConfiguration;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.net.URL;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.flink.configuration.ConfigConstants.KWAI_FLINK_CLIENT_HADOOP_CONFIG_FILE_NAME;

/**
 * The yarn implementation of the resource manager. Used when the system is started
 * via the resource framework YARN.
 */
public class YarnResourceManager extends ActiveResourceManager<YarnWorkerNode>
		implements AMRMClientAsync.CallbackHandler, NMClientAsync.CallbackHandler {

	private static final Priority RM_REQUEST_PRIORITY = Priority.newInstance(1);

	/** YARN container map. Package private for unit test purposes. */
	private final ConcurrentMap<ResourceID, YarnWorkerNode> workerNodeMap;
	/** Environment variable name of the final container id used by the YarnResourceManager.
	 * Container ID generation may vary across Hadoop versions. */
	static final String ENV_FLINK_CONTAINER_ID = "_FLINK_CONTAINER_ID";

	/** Environment variable name of the hostname given by the YARN.
	 * In task executor we use the hostnames given by YARN consistently throughout akka */
	static final String ENV_FLINK_NODE_ID = "_FLINK_NODE_ID";

	static final String ERROR_MASSAGE_ON_SHUTDOWN_REQUEST = "Received shutdown request from YARN ResourceManager.";

	/** Default heartbeat interval between this resource manager and the YARN ResourceManager. */
	private final int yarnHeartbeatIntervalMillis;

	private final YarnConfiguration yarnConfig;

	@Nullable
	private final String webInterfaceUrl;

	/** The heartbeat interval while the resource master is waiting for containers. */
	private final int containerRequestHeartbeatIntervalMillis;

	/** Client to communicate with the Resource Manager (YARN's master). */
	private AMRMClientAsync<AMRMClient.ContainerRequest> resourceManagerClient;

	/** Client to communicate with the Node manager and launch TaskExecutor processes. */
	private NMClientAsync nodeManagerClient;

	/** The number of containers requested, but not yet granted. */
	private AtomicInteger numPendingContainerRequests;

	private final Resource resource;

	private Blacklist blacklist;
	private List<String> lastTmpBlacklist;

	private Map<JobID, JobStatus> jobStatusMap = new HashMap<>();
	private final int maxPreRequestContainers;
	private int preRequestContainers;
	private Set<Priority> prioritySet = new HashSet<>();

	private final long slowContainerCheckSec;
	private final int slowContainerReplaceMaxNum;
	private final AtomicInteger slowContainerReplaceNum = new AtomicInteger(0);

	/**
	 * executor for start yarn container.
	 */
	@VisibleForTesting
	protected ScheduledExecutorService executor;

	public YarnResourceManager(
			RpcService rpcService,
			String resourceManagerEndpointId,
			ResourceID resourceId,
			Configuration flinkConfig,
			Map<String, String> env,
			HighAvailabilityServices highAvailabilityServices,
			HeartbeatServices heartbeatServices,
			SlotManager slotManager,
			JobLeaderIdService jobLeaderIdService,
			ClusterInformation clusterInformation,
			FatalErrorHandler fatalErrorHandler,
			@Nullable String webInterfaceUrl,
			ResourceManagerMetricGroup resourceManagerMetricGroup) {
		super(
			flinkConfig,
			env,
			rpcService,
			resourceManagerEndpointId,
			resourceId,
			highAvailabilityServices,
			heartbeatServices,
			slotManager,
			jobLeaderIdService,
			clusterInformation,
			fatalErrorHandler,
			resourceManagerMetricGroup);
		this.yarnConfig = new YarnConfiguration();
		if (flinkConfig.getBoolean(ResourceManagerOptions.KWAI_FLINK_CLIENT_UPLOAD_HADOOP_CONF)
			&& FileUtils.fileExistInClassPath(KWAI_FLINK_CLIENT_HADOOP_CONFIG_FILE_NAME,
			YarnJobClusterEntrypoint.class)) {
			yarnConfig.addResource(KWAI_FLINK_CLIENT_HADOOP_CONFIG_FILE_NAME);
			log.info("Kwai Flink: AM add resource {}", KWAI_FLINK_CLIENT_HADOOP_CONFIG_FILE_NAME);
		}
		this.workerNodeMap = new ConcurrentHashMap<>();
		final int yarnHeartbeatIntervalMS = flinkConfig.getInteger(
				YarnConfigOptions.HEARTBEAT_DELAY_SECONDS) * 1000;

		final long yarnExpiryIntervalMS = yarnConfig.getLong(
				YarnConfiguration.RM_AM_EXPIRY_INTERVAL_MS,
				YarnConfiguration.DEFAULT_RM_AM_EXPIRY_INTERVAL_MS);

		if (yarnHeartbeatIntervalMS >= yarnExpiryIntervalMS) {
			log.warn("The heartbeat interval of the Flink Application master ({}) is greater " +
					"than YARN's expiry interval ({}). The application is likely to be killed by YARN.",
					yarnHeartbeatIntervalMS, yarnExpiryIntervalMS);
		}
		yarnHeartbeatIntervalMillis = yarnHeartbeatIntervalMS;
		containerRequestHeartbeatIntervalMillis = flinkConfig.getInteger(YarnConfigOptions.CONTAINER_REQUEST_HEARTBEAT_INTERVAL_MILLISECONDS);
		numPendingContainerRequests = new AtomicInteger(0);

		this.webInterfaceUrl = webInterfaceUrl;
		this.resource = Resource.newInstance(defaultMemoryMB, taskExecutorProcessSpec.getCpuCores().getValue().intValue());

		this.blacklist = new Blacklist(flinkConfig);

		this.executor = Executors.newScheduledThreadPool(
			flinkConfig.getInteger(YarnConfigOptions.CONTAINER_LAUNCHER_NUMBER));

		// If enableHostRedundantTaskManagers is true, no need to pre-request containers.
		this.maxPreRequestContainers = flinkConfig.getBoolean(ResourceManagerOptions.ENABLE_HOST_REDUNDANT_TASKMANAGERS)
			? 0 : flinkConfig.getInteger(ResourceManagerOptions.MAX_PRE_REQUEST_CONTAINERS);
		this.preRequestContainers = 0;

		Preconditions.checkArgument(flinkConfig.getInteger(YarnConfigOptions.SLOW_CONTAINER_REPLACE_MAX_NUM) > 0,
			"yarn.slow-container.replace.max-num should be bigger than 0.");
		this.slowContainerCheckSec = flinkConfig.getLong(YarnConfigOptions.SLOW_CONTAINER_CHECK_SEC);
		this.slowContainerReplaceMaxNum = flinkConfig.getInteger(YarnConfigOptions.SLOW_CONTAINER_REPLACE_MAX_NUM);
	}

	protected AMRMClientAsync<AMRMClient.ContainerRequest> createAndStartResourceManagerClient(
			YarnConfiguration yarnConfiguration,
			int yarnHeartbeatIntervalMillis,
			@Nullable String webInterfaceUrl) throws Exception {
		AMRMClientAsync<AMRMClient.ContainerRequest> resourceManagerClient = AMRMClientAsync.createAMRMClientAsync(
			yarnHeartbeatIntervalMillis,
			this);

		resourceManagerClient.init(yarnConfiguration);
		resourceManagerClient.start();

		//TODO: change akka address to tcp host and port, the getAddress() interface should return a standard tcp address
		Tuple2<String, Integer> hostPort = parseHostPort(getAddress());

		final int restPort;

		if (webInterfaceUrl != null) {
			final int lastColon = webInterfaceUrl.lastIndexOf(':');

			if (lastColon == -1) {
				restPort = -1;
			} else {
				restPort = Integer.valueOf(webInterfaceUrl.substring(lastColon + 1));
			}
		} else {
			restPort = -1;
		}

		final RegisterApplicationMasterResponse registerApplicationMasterResponse =
			resourceManagerClient.registerApplicationMaster(hostPort.f0, restPort, webInterfaceUrl);
		getContainersFromPreviousAttempts(registerApplicationMasterResponse);

		return resourceManagerClient;
	}

	private void getContainersFromPreviousAttempts(final RegisterApplicationMasterResponse registerApplicationMasterResponse) {
		final List<Container> containersFromPreviousAttempts =
			new RegisterApplicationMasterResponseReflector(log).getContainersFromPreviousAttempts(registerApplicationMasterResponse);

		log.info("Recovered {} containers from previous attempts ({}).", containersFromPreviousAttempts.size(), containersFromPreviousAttempts);

		for (final Container container : containersFromPreviousAttempts) {
			workerNodeMap.put(new ResourceID(container.getId().toString()), new YarnWorkerNode(container));
		}
	}

	protected NMClientAsync createAndStartNodeManagerClient(YarnConfiguration yarnConfiguration) {
		// create the client to communicate with the node managers
		NMClientAsync nodeManagerClient = NMClientAsync.createNMClientAsync(this);
		nodeManagerClient.init(yarnConfiguration);
		nodeManagerClient.start();
		return nodeManagerClient;
	}

	@Override
	protected Configuration loadClientConfiguration() {
		return GlobalConfiguration.loadConfiguration(env.get(ApplicationConstants.Environment.PWD.key()));
	}

	@Override
	protected void initialize() throws ResourceManagerException {
		try {
			resourceManagerClient = createAndStartResourceManagerClient(
				yarnConfig,
				yarnHeartbeatIntervalMillis,
				webInterfaceUrl);
		} catch (Exception e) {
			throw new ResourceManagerException("Could not start resource manager client.", e);
		}

		nodeManagerClient = createAndStartNodeManagerClient(yarnConfig);
	}

	@Override
	public CompletableFuture<Void> onStop() {
		log.info("Begin to stop YarnResourceManager.");
		// shut down all components
		Throwable firstException = null;

		long startTime = System.currentTimeMillis();
		if (resourceManagerClient != null) {
			try {
				resourceManagerClient.stop();
			} catch (Throwable t) {
				firstException = t;
			}
		}
		log.info("It takes {} milliseconds to stop resourceManagerClient.", System.currentTimeMillis() - startTime);

		startTime = System.currentTimeMillis();
		if (nodeManagerClient != null) {
			try {
				nodeManagerClient.stop();
			} catch (Throwable t) {
				firstException = ExceptionUtils.firstOrSuppressed(t, firstException);
			}
		}
		log.info("It takes {} milliseconds to stop nodeManagerClient.", System.currentTimeMillis() - startTime);

		if (executor != null) {
			try {
				executor.shutdownNow();
			} catch (Throwable t) {
				executor.shutdownNow();
				firstException = ExceptionUtils.firstOrSuppressed(t, firstException);
			}
		}

		return getStopTerminationFutureOrCompletedExceptionally(firstException);
	}

	@Override
	protected void internalDeregisterApplication(
			ApplicationStatus finalStatus,
			@Nullable String diagnostics,
			Optional<String> jobID) {

		// first, de-register from YARN
		FinalApplicationStatus yarnStatus = getYarnStatus(finalStatus);
		log.info("Unregister application from the YARN Resource Manager with final status {}.", yarnStatus);

		final Optional<URL> historyServerURL = HistoryServerUtils.getHistoryServerURL(flinkConfig, jobID);

		final String appTrackingUrl = historyServerURL.map(URL::toString).orElse("");

		try {
			resourceManagerClient.unregisterApplicationMaster(yarnStatus, diagnostics, appTrackingUrl);
			log.info("Success to unregister application master.");
		} catch (Throwable t) {
			log.error("Could not unregister the application master.", t);
		}

		Utils.deleteApplicationFiles(env);
	}

	@Override
	public Collection<ResourceProfile> startNewWorker(ResourceProfile resourceProfile, Map<String, Object> extraInfo) {
		if (!resourceProfilesPerWorker.iterator().next().isMatching(resourceProfile)
			|| !isLastPrioritySatisfied(extraInfo)) {
			return Collections.emptyList();
		}

		if (!hasPendingPreRequestContainers()) {
			requestYarnContainer(extraInfo);
		}

		return resourceProfilesPerWorker;
	}

	private boolean isLastPrioritySatisfied(Map<String, Object> extraInfo) {
		Object object = extractPriorityValue(extraInfo);
		if (object == null) {
			// No priority means default RM_REQUEST_PRIORITY and no need to care about last priority.
			return true;
		}

		final List<? extends Collection<AMRMClient.ContainerRequest>> lastPriorityRequests =
			resourceManagerClient.getMatchingRequests(
				Priority.newInstance((int) object - 1),
				ResourceRequest.ANY,
				getContainerResource());

		if (lastPriorityRequests.isEmpty()) {
			return true;
		} else {
			log.warn("Last priority requests {} are not satisfied.", lastPriorityRequests.get(0));
			return false;
		}
	}

	private boolean hasPendingPreRequestContainers() {
		if (pendingPreRequestContainers > 0) {
			log.info("{} containers are in the way, reuse one to avoid duplicate-request", pendingPreRequestContainers);
			--pendingPreRequestContainers;
			return true;
		} else {
			return false;
		}
	}

	@VisibleForTesting
	Resource getContainerResource() {
		return resource;
	}

	@Override
	public boolean stopWorker(final YarnWorkerNode workerNode) {
		final Container container = workerNode.getContainer();
		log.info("Stopping container {}.", container.getId());
		nodeManagerClient.stopContainerAsync(container.getId(), container.getNodeId());
		resourceManagerClient.releaseAssignedContainer(container.getId());
		workerNodeMap.remove(workerNode.getResourceID());
		return true;
	}

	@Override
	protected YarnWorkerNode workerStarted(ResourceID resourceID) {
		return workerNodeMap.get(resourceID);
	}

	// ------------------------------------------------------------------------
	//  AMRMClientAsync CallbackHandler methods
	// ------------------------------------------------------------------------

	@Override
	public float getProgress() {
		// Temporarily need not record the total size of asked and allocated containers
		return 1;
	}

	@Override
	public void onContainersCompleted(final List<ContainerStatus> statuses) {
		runAsync(() -> {
				log.debug("YARN ResourceManager reported the following containers completed: {}.", statuses);
				for (final ContainerStatus containerStatus : statuses) {

					final ResourceID resourceId = new ResourceID(containerStatus.getContainerId().toString());
					final YarnWorkerNode yarnWorkerNode = workerNodeMap.remove(resourceId);
					String diagnostics = containerStatus.getDiagnostics();
					if (yarnWorkerNode != null && yarnWorkerNode.getContainer() != null) {
						if (diagnostics == null) {
							diagnostics = "Kwai flink: " + resourceId + " has Completed";
						}
						diagnostics = diagnostics + "; NM address is " + yarnWorkerNode.getContainer().getNodeHttpAddress();

						String nodeAndPort = yarnWorkerNode.getContainer().getNodeHttpAddress();
						// Report blacklist when container is completed by yarn.
						// For example, container is started on bad-disk host.
						if (!taskExecutors.containsKey(resourceId)
							&& nodeAndPort != null
							&& nodeAndPort.split(":").length == 2) {
							reportBlackNode(new BlackNode(nodeAndPort.split(":")[0], resourceId));
						}
					}

					// Eagerly close the connection with task manager.
					// Maybe request another container in the following method.
					closeTaskManagerConnection(resourceId, new Exception(diagnostics));
				}
			}
		);
	}

	@Override
	public void onContainersAllocated(List<Container> containers) {
		runAsync(() -> {
			log.info("Received {} containers with {} pending container requests.", containers.size(), numPendingContainerRequests.get());
			final Collection<AMRMClient.ContainerRequest> pendingRequests = getPendingRequests();
			final Iterator<AMRMClient.ContainerRequest> pendingRequestsIterator = pendingRequests.iterator();

			// number of allocated containers can be larger than the number of pending container requests
			final int numAcceptedContainers = Math.min(containers.size(), numPendingContainerRequests.get());
			final List<Container> requiredContainers = containers.subList(0, numAcceptedContainers);
			final List<Container> excessContainers = containers.subList(numAcceptedContainers, containers.size());

			for (int i = 0; i < requiredContainers.size(); i++) {
				removeContainerRequest(pendingRequestsIterator.next());
			}

			excessContainers.forEach(this::returnExcessContainer);
			requiredContainers.forEach(this::startTaskExecutorInContainer);

			if (slowContainerCheckSec > 0) {
				executor.schedule(() -> {
					for (Container container : requiredContainers) {
						String host = container.getNodeId().getHost();
						ResourceID resourceId = new ResourceID(container.getId().toString());
						if (!taskExecutors.containsKey(resourceId)) {
							log.warn("It takes more than {} seconds to start and register {} in {}.",
								slowContainerCheckSec, resourceId, host);
							if (slowContainerReplaceNum.addAndGet(1) <= slowContainerReplaceMaxNum) {
								blacklist.reportAndUpdateNormalBlacklist(new BlackNode(host, null));
								requestYarnContainer(null);
							}
						}
					}
				}, slowContainerCheckSec, TimeUnit.SECONDS);
			}

			// if we are waiting for no further containers, we can go to the
			// regular heartbeat interval
			if (numPendingContainerRequests.get() <= 0) {
				resourceManagerClient.setHeartbeatInterval(yarnHeartbeatIntervalMillis);
			}
		});
	}

	private void startTaskExecutorInContainer(Container container) {
		final String containerIdStr = container.getId().toString();
		final ResourceID resourceId = new ResourceID(containerIdStr);

		workerNodeMap.put(resourceId, new YarnWorkerNode(container));
		executor.execute(() -> {
			try {
				if (workerNodeMap.get(resourceId) == null) {
					log.info("Skip launching container {}, container doesn't exist in container worker map",
						containerIdStr);
					return;
				}

				// Context information used to start a TaskExecutor Java process
				ContainerLaunchContext taskExecutorLaunchContext = createTaskExecutorLaunchContext(
					containerIdStr,
					container.getNodeId().getHost());

				nodeManagerClient.startContainerAsync(container, taskExecutorLaunchContext);
			} catch (Throwable t) {
				releaseFailedContainerAndRequestNewContainerIfRequired(container.getId(), t);
			}
		});
	}

	private void releaseFailedContainerAndRequestNewContainerIfRequired(ContainerId containerId, Throwable throwable) {
		validateRunsInMainThread();

		log.error("Could not start TaskManager in container {}.", containerId, throwable);

		final ResourceID resourceId = new ResourceID(containerId.toString());
		reportBlackNode(new BlackNode(workerNodeMap.get(resourceId).getContainer().getNodeId().getHost(), null));
		// release the failed container
		workerNodeMap.remove(resourceId);
		resourceManagerClient.releaseAssignedContainer(containerId);
		// and ask for a new one
		requestYarnContainerIfRequired();
	}

	private void returnExcessContainer(Container excessContainer) {
		log.info("Returning excess container {}.", excessContainer.getId());
		resourceManagerClient.releaseAssignedContainer(excessContainer.getId());
	}

	private void removeContainerRequest(AMRMClient.ContainerRequest pendingContainerRequest) {
		numPendingContainerRequests.decrementAndGet();

		log.info("Removing container request {}. Pending container requests {}.", pendingContainerRequest, numPendingContainerRequests.get());

		resourceManagerClient.removeContainerRequest(pendingContainerRequest);
	}

	private Collection<AMRMClient.ContainerRequest> getPendingRequests() {
		final Collection<AMRMClient.ContainerRequest> matchingContainerRequests = getMatchingContainerRequests();

		Preconditions.checkState(
			matchingContainerRequests.size() == numPendingContainerRequests.get(),
			"The RMClient's and YarnResourceManagers internal state about the number of pending container requests has diverged. Number client's pending container requests %s != Number RM's pending container requests %s.", matchingContainerRequests.size(), numPendingContainerRequests.get());

		return matchingContainerRequests;
	}

	private Collection<AMRMClient.ContainerRequest> getMatchingContainerRequests() {
		final Collection<AMRMClient.ContainerRequest> matchingContainerRequests = new ArrayList<>(Collections.emptyList());

		for (Priority priority: prioritySet) {
			final List<? extends Collection<AMRMClient.ContainerRequest>> matchingRequests =
				resourceManagerClient.getMatchingRequests(
					priority,
					ResourceRequest.ANY,
					getContainerResource());
			if (!matchingRequests.isEmpty()) {
				matchingContainerRequests.addAll(matchingRequests.get(0));
			}
		}

		return matchingContainerRequests;
	}

	@Override
	public void onShutdownRequest() {
		onFatalError(new ResourceManagerException(ERROR_MASSAGE_ON_SHUTDOWN_REQUEST));
	}

	@Override
	public void onNodesUpdated(List<NodeReport> list) {
		// We are not interested in node updates
	}

	@Override
	public void onError(Throwable error) {
		onFatalError(error);
	}

	// ------------------------------------------------------------------------
	//  NMClientAsync CallbackHandler methods
	// ------------------------------------------------------------------------
	@Override
	public void onContainerStarted(ContainerId containerId, Map<String, ByteBuffer> map) {
		log.debug("Succeeded to call YARN Node Manager to start container {}.", containerId);
	}

	@Override
	public void onContainerStatusReceived(ContainerId containerId, ContainerStatus containerStatus) {
		// We are not interested in getting container status
	}

	@Override
	public void onContainerStopped(ContainerId containerId) {
		log.debug("Succeeded to call YARN Node Manager to stop container {}.", containerId);
	}

	@Override
	public void onStartContainerError(ContainerId containerId, Throwable t) {
		runAsync(() -> releaseFailedContainerAndRequestNewContainerIfRequired(containerId, t));
	}

	@Override
	public void onGetContainerStatusError(ContainerId containerId, Throwable throwable) {
		// We are not interested in getting container status
	}

	@Override
	public void onStopContainerError(ContainerId containerId, Throwable throwable) {
		log.warn("Error while calling YARN Node Manager to stop container {}.", containerId, throwable);
	}

	// ------------------------------------------------------------------------
	//  Utility methods
	// ------------------------------------------------------------------------

	/**
	 * Converts a Flink application status enum to a YARN application status enum.
	 * @param status The Flink application status.
	 * @return The corresponding YARN application status.
	 */
	private FinalApplicationStatus getYarnStatus(ApplicationStatus status) {
		if (status == null) {
			return FinalApplicationStatus.UNDEFINED;
		}
		else {
			switch (status) {
				case SUCCEEDED:
					return FinalApplicationStatus.SUCCEEDED;
				case UNKNOWN:
				case FAILED:
					return FinalApplicationStatus.FAILED;
				case CANCELED:
					return FinalApplicationStatus.KILLED;
				default:
					return FinalApplicationStatus.UNDEFINED;
			}
		}
	}

	// parse the host and port from akka address,
	// the akka address is like akka.tcp://flink@100.81.153.180:49712/user/$a
	private static Tuple2<String, Integer> parseHostPort(String address) {
		String[] hostPort = address.split("@")[1].split(":");
		String host = hostPort[0];
		String port = hostPort[1].split("/")[0];
		return new Tuple2<>(host, Integer.valueOf(port));
	}

	/**
	 * Request new container if pending containers cannot satisfy pending slot requests.
	 */
	private void requestYarnContainerIfRequired() {
		if (isRequiredMoreThanPending()) {
			requestYarnContainer(null);
		}
	}

	private boolean isRequiredMoreThanPending() {
		int requiredTaskManagerSlots = getNumberRequiredTaskManagerSlots();
		int pendingTaskManagerSlots = numPendingContainerRequests.get() * numSlotsPerTaskManager;
		return requiredTaskManagerSlots > pendingTaskManagerSlots;
	}

	@Override
	protected void preRequestContainerIfRequired(final ResourceID completedResourceId) {
		// If pending container is allocated fail, allocate another one. This hardly happen.
		if (isRequiredMoreThanPending()) {
			requestYarnContainer(null);
			return;
		}

		if (preRequestContainers < maxPreRequestContainers) {
			if (hasRunningJob(completedResourceId)) {
				++preRequestContainers;
				++pendingPreRequestContainers;
				log.info("Request yarn container in advance. preRequestContainers is {}, limit is {}",
					preRequestContainers, maxPreRequestContainers);
				requestYarnContainer(null);
			} else {
				log.info("No job is running in {}. No need to preRequest container", completedResourceId);
			}
		} else {
			log.warn("preRequestContainers({}) is beyond limit {}", preRequestContainers, maxPreRequestContainers);
		}
	}

	private boolean hasRunningJob(final ResourceID resourceId) {
		boolean flag = false;
		for (JobID jobID: getJobIDSet(resourceId)) {
			JobStatus jobStatus = jobStatusMap.get(jobID);
			if (jobStatus == null) {
				log.warn("Job {}'s jobStatus is not notified to ResourceManager", jobID);
			} else if (JobStatus.RESTARTING.equals(jobStatus) || JobStatus.RUNNING.equals(jobStatus)) {
				// RESTARTING is the most common.
				flag = true;
				log.info("Job {} has task in {}. JobStatus is {}", jobID, resourceId, jobStatus);
			}
		}
		return flag;
	}

	@Override
	public void jobStatusChanged(JobID jobID, JobStatus newJobStatus) {
		jobStatusMap.put(jobID, newJobStatus);
		if (JobStatus.RUNNING.equals(newJobStatus)) {
			log.info("Reset preRequestContainers to 0 when job becomes running");
			preRequestContainers = 0;
		} else if (JobStatus.RESTARTING.equals(newJobStatus)) {
			log.info("Reset slowContainerReplaceNum to 0 when job restarts.");
			slowContainerReplaceNum.set(0);
		}
	}

	private void requestYarnContainer(Map<String, Object> extraInfo) {
		updateBlacklist(extraInfo);
		resourceManagerClient.addContainerRequest(getContainerRequest(extraInfo));

		// make sure we transmit the request fast and receive fast news of granted allocations
		resourceManagerClient.setHeartbeatInterval(containerRequestHeartbeatIntervalMillis);
		numPendingContainerRequests.getAndIncrement();

		log.info("Requesting new TaskExecutor container with resources {}. Number pending requests {}.",
			resource,
			numPendingContainerRequests);
	}

	// Yarn can not support batch interface and blacklist is updated incrementally in one heartbeat.
	// If hostBakContainer and normal container requests are in the same heartbeat, blacklist may be mixed.
	// At most time, hostBakContainer requests happen when job is running.
	private void updateBlacklist(Map<String, Object> extraInfo) {
		List<String> newTmpBlacklist = null;
		if (extraInfo != null && extraInfo.get(ResourceManager.TMP_BLACKLIST) != null) {
			newTmpBlacklist = (List<String>) extraInfo.get(ResourceManager.TMP_BLACKLIST);
		}

		if (lastTmpBlacklist != null && newTmpBlacklist != null) {
			lastTmpBlacklist.removeAll(newTmpBlacklist);
		}

		log.debug("newTmpBlacklist are {}, lastTmpBlacklist are {}", newTmpBlacklist, lastTmpBlacklist);

		blacklist.updateTmpBlacklist(newTmpBlacklist, lastTmpBlacklist);
		blacklist.updateYarnBlackList(resourceManagerClient);

		lastTmpBlacklist = newTmpBlacklist;
	}

	@Nonnull
	@VisibleForTesting
	AMRMClient.ContainerRequest getContainerRequest(Map<String, Object> extraInfo) {
		Priority priority = getPriority(extraInfo);
		prioritySet.add(priority);
		return new AMRMClient.ContainerRequest(getContainerResource(), null, null, priority);
	}

	private Priority getPriority(Map<String, Object> extraInfo) {
		Object object = extractPriorityValue(extraInfo);
		return object != null ? Priority.newInstance((int) object) : RM_REQUEST_PRIORITY;
	}

	private Object extractPriorityValue(Map<String, Object> extraInfo) {
		return Optional.ofNullable(extraInfo).map(info -> info.get(ResourceManager.PRIORITY)).orElse(null);
	}

	private ContainerLaunchContext createTaskExecutorLaunchContext(
		String containerId,
		String host) throws Exception {

		// init the ContainerLaunchContext
		final String currDir = env.get(ApplicationConstants.Environment.PWD.key());

		final Configuration taskManagerConfig = BootstrapTools.cloneConfiguration(flinkConfig);

		final String taskManagerDynamicProperties =
			BootstrapTools.getDynamicPropertiesAsString(flinkClientConfig, taskManagerConfig);

		log.debug("TaskManager configuration: {}", taskManagerConfig);

		final ContaineredTaskManagerParameters taskManagerParameters =
				ContaineredTaskManagerParameters.create(taskManagerConfig, taskExecutorProcessSpec, numSlotsPerTaskManager);

		log.info("TaskExecutor {} will be started on {} with {}.",
			containerId,
			host,
			taskExecutorProcessSpec);

		ContainerLaunchContext taskExecutorLaunchContext = Utils.createTaskExecutorContext(
			flinkConfig,
			yarnConfig,
			env,
			taskManagerParameters,
			taskManagerDynamicProperties,
			currDir,
			YarnTaskExecutorRunner.class,
			log);

		// set a special environment variable to uniquely identify this container
		taskExecutorLaunchContext.getEnvironment()
				.put(ENV_FLINK_CONTAINER_ID, containerId);
		taskExecutorLaunchContext.getEnvironment()
				.put(ENV_FLINK_NODE_ID, host);
		return taskExecutorLaunchContext;
	}

	@Override
	protected double getCpuCores(final Configuration configuration) {
		int fallback = configuration.getInteger(YarnConfigOptions.VCORES);
		double cpuCoresDouble = TaskExecutorProcessUtils.getCpuCoresWithFallback(configuration, fallback).getValue().doubleValue();
		@SuppressWarnings("NumericCastThatLosesPrecision")
		long cpuCoresLong = Math.max((long) Math.ceil(cpuCoresDouble), 1L);
		//noinspection FloatingPointEquality
		if (cpuCoresLong != cpuCoresDouble) {
			log.info(
				"The amount of cpu cores must be a positive integer on Yarn. Rounding {} up to the closest positive integer {}.",
				cpuCoresDouble,
				cpuCoresLong);
		}
		if (cpuCoresLong > Integer.MAX_VALUE) {
			throw new IllegalConfigurationException(String.format(
				"The amount of cpu cores %d cannot exceed Integer.MAX_VALUE: %d",
				cpuCoresLong,
				Integer.MAX_VALUE));
		}
		//noinspection NumericCastThatLosesPrecision
		return cpuCoresLong;
	}

	@Override
	public void reportBlackNode(@Nullable BlackNode node) {
		log.info("Received blackNode {}", node);
		blacklist.reportAndUpdatePendingBlacklist(node);
		checkBadContainer(node.getHostName(), node.getContainerId());
	}

	private void checkBadContainer(String hostName, ResourceID containerId) {
		if (blacklist.isBadContainer(hostName, containerId) && workerNodeMap.get(containerId) != null) {
			log.warn("{}'s {} is bad. Kill it at once.", hostName, containerId);
			stopWorker(workerNodeMap.get(containerId));
			closeTaskManagerConnection(containerId,
				new FlinkException("Need to add host " + hostName + "(" + containerId + ") to the blacklist."));
			blacklist.cleanBadContainer(hostName, containerId);
		}
	}
}
