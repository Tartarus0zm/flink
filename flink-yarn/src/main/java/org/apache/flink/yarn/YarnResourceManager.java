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

import static org.apache.flink.configuration.ConfigConstants.KWAI_FLINK_CLIENT_HADOOP_CONFIG_FILE_NAME;
import static org.apache.flink.configuration.CoreOptions.DEFAULT_REGION_KWS_PATH;
import static org.apache.flink.configuration.CoreOptions.DEFAULT_REGION_KWS_PATH_MAP;
import static org.apache.flink.configuration.CoreOptions.JOB_FAST_FAIL_WHEN_KWS_CREDENTIAL_ERROR;
import static org.apache.flink.configuration.CoreOptions.KWS_KAUTH_ADDRESS;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import org.apache.commons.lang.StringUtils;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.configuration.ResourceManagerOptions;
import org.apache.flink.runtime.clusterframework.ApplicationStatus;
import org.apache.flink.runtime.clusterframework.BootstrapTools;
import org.apache.flink.runtime.clusterframework.ContaineredTaskManagerParameters;
import org.apache.flink.runtime.clusterframework.TaskExecutorProcessSpec;
import org.apache.flink.runtime.clusterframework.TaskExecutorProcessUtils;
import org.apache.flink.runtime.clusterframework.types.BlackNode;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.concurrent.FutureUtils;
import org.apache.flink.runtime.entrypoint.ClusterInformation;
import org.apache.flink.runtime.heartbeat.HeartbeatServices;
import org.apache.flink.runtime.highavailability.HighAvailabilityServices;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.metrics.groups.ResourceManagerMetricGroup;
import org.apache.flink.runtime.resourcemanager.ActiveResourceManager;
import org.apache.flink.runtime.resourcemanager.AllocateResourceResult;
import org.apache.flink.runtime.resourcemanager.JobLeaderIdService;
import org.apache.flink.runtime.resourcemanager.ResourceManager;
import org.apache.flink.runtime.resourcemanager.WorkerResourceSpec;
import org.apache.flink.runtime.resourcemanager.exceptions.ResourceManagerException;
import org.apache.flink.runtime.resourcemanager.slotmanager.SlotManager;
import org.apache.flink.runtime.rpc.FatalErrorHandler;
import org.apache.flink.runtime.rpc.RpcService;
import org.apache.flink.runtime.webmonitor.history.HistoryServerUtils;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FileUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.HttpUtil;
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

import java.net.InetAddress;
import java.net.URL;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The yarn implementation of the resource manager. Used when the system is started
 * via the resource framework YARN.
 */
public class YarnResourceManager extends ActiveResourceManager<YarnWorkerNode>
		implements AMRMClientAsync.CallbackHandler, NMClientAsync.CallbackHandler {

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

	/** Request resource futures, keyed by container's TaskExecutorProcessSpec. */
	private final Map<TaskExecutorProcessSpec, Queue<CompletableFuture<YarnWorkerNode>>> requestResourceFutures;

	private final RegisterApplicationMasterResponseReflector registerApplicationMasterResponseReflector;

	protected TaskExecutorProcessSpecContainerResourcePriorityAdapter taskExecutorProcessSpecContainerResourcePriorityAdapter;

	private WorkerResourceSpec defaultWorkerResourceSpec;

	/** Client to communicate with the Node manager and launch TaskExecutor processes. */
	private NMClientAsync nodeManagerClient;

	private final Resource resource;

	private Blacklist blacklist;
	private List<String> lastTmpBlacklist;

	private Map<JobID, JobStatus> jobStatusMap = new HashMap<>();
	private final int maxPreRequestContainers;
	private int preRequestContainers;

	private final long slowContainerCheckSec;
	private final int slowContainerReplaceMaxNum;
	private final AtomicInteger slowContainerReplaceNum = new AtomicInteger(0);

	/**
	 * executor for start yarn container.
	 */
	@VisibleForTesting
	protected ScheduledExecutorService executor;

	private final long yarnBlackNodeTimeout;
	private final String kwaiFlinkDocument;

	private final AtomicInteger reAllocatedContainerNum = new AtomicInteger();
	private int recoveredContainerNum = 0;

    /** Cache KWS_SERVICE_CREDENTIAL of ip for reducing visit kauth. */
    private final Map<String, String> hostKwsCredential;

    /** The request kauth path of region used for get kws token. */
    private final Map<String, String> kwsRegionPath;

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
		this.yarnConfig = Utils.getYarnAndHadoopConfiguration(flinkConfig);
		this.requestResourceFutures = new HashMap<>();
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

		this.registerApplicationMasterResponseReflector = new RegisterApplicationMasterResponseReflector(log);

		this.defaultWorkerResourceSpec = WorkerResourceSpec.fromTaskExecutorProcessSpec(taskExecutorProcessSpec);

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

		yarnBlackNodeTimeout = flinkConfig.getLong(YarnConfigOptions.BLACK_NODE_TIMEOUT);
		kwaiFlinkDocument = flinkConfig.getString(CoreOptions.KWAI_FLINK_DOCUMENT);
        this.hostKwsCredential = new ConcurrentHashMap<>();
        this.kwsRegionPath = new HashMap<>(DEFAULT_REGION_KWS_PATH_MAP);
        this.kwsRegionPath.putAll(
                this.flinkConfig.get(CoreOptions.KWS_KAUTH_PATH) == null
                        ? Collections.emptyMap()
                        : this.flinkConfig.get(CoreOptions.KWS_KAUTH_PATH));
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

		taskExecutorProcessSpecContainerResourcePriorityAdapter =
			new TaskExecutorProcessSpecContainerResourcePriorityAdapter(
				registerApplicationMasterResponse.getMaximumResourceCapability(),
				new HashMap<>());

		return resourceManagerClient;
	}

	private void getContainersFromPreviousAttempts(final RegisterApplicationMasterResponse registerApplicationMasterResponse) {
		final List<Container> containersFromPreviousAttempts =
			registerApplicationMasterResponseReflector.getContainersFromPreviousAttempts(registerApplicationMasterResponse);

		log.info("Recovered {} containers from previous attempts ({}).", containersFromPreviousAttempts.size(), containersFromPreviousAttempts);
		recoveredContainerNum = containersFromPreviousAttempts.size();

		for (final Container container : containersFromPreviousAttempts) {
			workerNodeMap.put(new ResourceID(container.getId().toString()), new YarnWorkerNode(container));
		}

		reAllocateContainersIfTimeout(containersFromPreviousAttempts, containersFromPreviousAttempts.size());
	}

	@VisibleForTesting
	void reAllocateContainersIfTimeout(List<Container> containers, int requestLimit) {
		for (Container container: containers) {
			unregisteredTaskExecutors.add(new ResourceID(container.getId().toString()));
		}

		getMainThreadExecutor().schedule(() -> {
			Set<ResourceID> dealtTaskExecutors = new HashSet<>();
			for (Container container: containers) {
				ResourceID resourceId = new ResourceID(container.getId().toString());
				int requestNum = 0;
				if (unregisteredTaskExecutors.contains(resourceId) && ++requestNum <= requestLimit) {
					dealtTaskExecutors.add(resourceId);
					String host = container.getNodeId().getHost();
					log.warn("It takes more than {} seconds to register the container {} in {}.",
						slowContainerCheckSec, resourceId, host);
					requestYarnContainer(WorkerResourceSpec.fromTaskExecutorProcessSpec(taskExecutorProcessSpec), null, 1);
					reAllocatedContainerNum.addAndGet(1);
				}
			}
			unregisteredTaskExecutors.removeAll(dealtTaskExecutors);
		}, slowContainerCheckSec, TimeUnit.SECONDS);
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
	public AllocateResourceResult startNewWorker(WorkerResourceSpec workerResourceSpec, Map<String, Object> extraInfo) {
		return startNewWorker(workerResourceSpec, extraInfo, 1).get(0);
	}

	@Override
	public CompletableFuture<Acknowledge> initBlacklistFromPrevious(Map<String, Long> addedBlacklist, Map<String, List<BlackNode>> pendingBlacklist) {
		blacklist.initBlacklistFromPrevious(addedBlacklist, pendingBlacklist);
		return CompletableFuture.completedFuture(Acknowledge.get());
	}

	@Override
	public List<AllocateResourceResult> startNewWorker(WorkerResourceSpec workerResourceSpec,
													   Map<String, Object> extraInfo, int number) {
		AllocateResourceResult resourceResult;

		if (!isLastPrioritySatisfied(extraInfo)) {
			resourceResult = AllocateResourceResult.FAILED;
		} else if (recoveredContainerNum + pendingPreRequestContainers < number) {
			recoveredContainerNum = 0;
			pendingPreRequestContainers = 0;
			requestYarnContainer(workerResourceSpec, extraInfo, number - recoveredContainerNum - pendingPreRequestContainers);
			resourceResult = AllocateResourceResult.SUCCESS;
		} else {
			// Reuse recoveredContainerNum firstly.
			recoveredContainerNum = 0;
			pendingPreRequestContainers = recoveredContainerNum + pendingPreRequestContainers - number;
			resourceResult = AllocateResourceResult.PRE_ALLOCATE;
		}

		List<AllocateResourceResult> resourceResults = new ArrayList<>();
		for (int i = 0; i < number; ++i) {
			resourceResults.add(resourceResult);
		}
		return resourceResults;
	}

	private boolean isLastPrioritySatisfied(Map<String, Object> extraInfo) {
		checkInitialized();
		Object object = taskExecutorProcessSpecContainerResourcePriorityAdapter.extractPriorityValue(extraInfo);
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
				checkInitialized();
				log.debug("YARN ResourceManager reported the following containers completed: {}.", statuses);
				for (final ContainerStatus containerStatus : statuses) {

					final ResourceID resourceId = new ResourceID(containerStatus.getContainerId().toString());
					final YarnWorkerNode yarnWorkerNode = workerNodeMap.remove(resourceId);
					String diagnostics = containerStatus.getDiagnostics();
					if (diagnostics == null) {
						diagnostics = "Kwai flink: " + resourceId + " has Completed";
					}
					diagnostics = processContainerStatus(containerStatus, diagnostics);

					Exception diagnosticsException = new Exception(diagnostics);
					if (yarnWorkerNode != null && yarnWorkerNode.getContainer() != null) {
						diagnosticsException = new Exception(diagnostics + "; NM address is " +
							yarnWorkerNode.getContainer().getNodeHttpAddress());
						Container container = yarnWorkerNode.getContainer();

						taskExecutorProcessSpecContainerResourcePriorityAdapter
							.removeReservedPriorityTaskExecutorProcessSpecAndResource(container.getPriority());

						String nodeAndPort = container.getNodeHttpAddress();
						// Report blacklist when container is completed by yarn.
						// For example, container is started on bad-disk host.
						if (!taskExecutors.containsKey(resourceId)
							&& nodeAndPort != null
							&& nodeAndPort.split(":").length == 2) {
							reportBlackNode(new BlackNode(nodeAndPort.split(":")[0], resourceId, diagnosticsException));
						}
					}

					// Eagerly close the connection with task manager.
					// Maybe request another container in the following method.
					closeTaskManagerConnection(resourceId, diagnosticsException);
				}
			}
		);
	}

	@Override
	public void onContainersAllocated(List<Container> containers) {
		runAsync(() -> {
			checkInitialized();

			log.info("Received {} containers.", containers.size());

			for (Map.Entry<Priority, List<Container>> entry : groupContainerByPriority(containers).entrySet()) {
				onContainersOfPriorityAllocated(entry.getKey(), entry.getValue());
			}

			// if we are waiting for no further containers, we can go to the
			// regular heartbeat interval
			if (getNumRequestedNotAllocatedWorkers() <= 0) {
				resourceManagerClient.setHeartbeatInterval(yarnHeartbeatIntervalMillis);
			}
		});
	}

	private void onContainersOfPriorityAllocated(Priority priority, List<Container> containers) {
		final Optional<TaskExecutorProcessSpecContainerResourcePriorityAdapter.TaskExecutorProcessSpecAndResource> taskExecutorProcessSpecAndResourceOpt =
			taskExecutorProcessSpecContainerResourcePriorityAdapter.getTaskExecutorProcessSpecAndResource(priority);

		Preconditions.checkState(taskExecutorProcessSpecAndResourceOpt.isPresent(),
			"Receive %s containers with unrecognized priority %s. This should not happen.",
			containers.size(), priority.getPriority());

		final TaskExecutorProcessSpec taskExecutorProcessSpec = taskExecutorProcessSpecAndResourceOpt.get().getTaskExecutorProcessSpec();
		final Resource resource = taskExecutorProcessSpecAndResourceOpt.get().getResource();

		final Queue<CompletableFuture<YarnWorkerNode>> pendingRequestResourceFutures =
			requestResourceFutures.getOrDefault(taskExecutorProcessSpec, new LinkedList<>());

		log.info("Received {} containers with priority {}, {} pending container requests.",
			containers.size(),
			priority,
			pendingRequestResourceFutures.size());

		final Iterator<Container> containerIterator = containers.iterator();

		int numAccepted = 0;
		while (containerIterator.hasNext() && !pendingRequestResourceFutures.isEmpty()) {
			final Container container = containerIterator.next();
			final ResourceID resourceId = getContainerResourceId(container);

			final CompletableFuture<YarnWorkerNode> requestResourceFuture = pendingRequestResourceFutures.poll();
			Preconditions.checkState(requestResourceFuture != null);

			if (pendingRequestResourceFutures.isEmpty()) {
				requestResourceFutures.remove(taskExecutorProcessSpec);
			}

			startTaskExecutorInContainerAsync(
				container, taskExecutorProcessSpec, resourceId, requestResourceFuture);

			numAccepted++;
		}

		if (pendingRequestResourceFutures.isEmpty()) {
			final List<AMRMClient.ContainerRequest> pendingContainerRequestIterator = resourceManagerClient.getMatchingRequests(priority, ResourceRequest.ANY, resource)
				.stream()
				.flatMap(Collection::stream)
				.collect(Collectors.toList());
			for (AMRMClient.ContainerRequest containerRequest: pendingContainerRequestIterator) {
				removeContainerRequest(containerRequest);
			}
			log.info("Remove {} container requests in yarn client when all the resources are allocated.",
				pendingContainerRequestIterator.size());
		}

		int numExcess = 0;
		while (containerIterator.hasNext()) {
			returnExcessContainer(containerIterator.next());
			numExcess++;
		}

		if (slowContainerCheckSec > 0) {
			reAllocateContainersIfTimeout(containers.subList(0, numAccepted), slowContainerReplaceMaxNum);
		}

		log.info("Accepted {} requested containers, returned {} excess containers, {} pending container requests of resource {} with priority {}.",
			numAccepted, numExcess, pendingRequestResourceFutures.size(), resource, priority);
	}

	public int getReAllocatedContainerNum() {
		return reAllocatedContainerNum.get();
	}

	private void startTaskExecutorInContainerAsync(
		Container container,
		TaskExecutorProcessSpec taskExecutorProcessSpec,
		ResourceID resourceId,
		CompletableFuture<YarnWorkerNode> requestResourceFuture) {

		final String containerIdStr = container.getId().toString();

		final CompletableFuture<ContainerLaunchContext> containerLaunchContextFuture =
			FutureUtils.supplyAsync(
				() ->
					createTaskExecutorLaunchContext(
						containerIdStr,
						container.getNodeId().getHost(),
						taskExecutorProcessSpec),
				executor);

		FutureUtils.assertNoException(
			containerLaunchContextFuture.handleAsync(
				(context, exception) -> {
					if (exception != null) {
						releaseFailedContainerAndRequestNewContainerIfRequired(container.getId(), exception);
						requestResourceFuture.completeExceptionally(exception);
						return null;
					}

					try {
						nodeManagerClient.startContainerAsync(container, context);
						requestResourceFuture.complete(new YarnWorkerNode(container, resourceId));
					} catch (Throwable t) {
						releaseFailedContainerAndRequestNewContainerIfRequired(container.getId(), t);
						requestResourceFuture.completeExceptionally(t);
					}

					return null;
				},
				getMainThreadExecutor()));
	}

	private void releaseFailedContainerAndRequestNewContainerIfRequired(ContainerId containerId, Throwable throwable) {
		validateRunsInMainThread();

		log.error("Could not start TaskManager in container {}.", containerId, throwable);

		final ResourceID resourceId = new ResourceID(containerId.toString());
		reportBlackNode(new BlackNode(workerNodeMap.get(resourceId).getContainer().getNodeId().getHost(), null, throwable));
		// release the failed container
		workerNodeMap.remove(resourceId);
		resourceManagerClient.releaseAssignedContainer(containerId);
		// and ask for a new one
		requestYarnContainerIfRequired();
	}

	private int getNumRequestedNotAllocatedWorkers() {
		return requestResourceFutures.values().stream().mapToInt(Queue::size).sum();
	}

	private void returnExcessContainer(Container excessContainer) {
		log.info("Returning excess container {}.", excessContainer.getId());
		resourceManagerClient.releaseAssignedContainer(excessContainer.getId());
	}

	private void removeContainerRequest(AMRMClient.ContainerRequest pendingContainerRequest) {
		resourceManagerClient.removeContainerRequest(pendingContainerRequest);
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

	@Override
	protected void stopTaskManagerAtOnce(final ResourceID resourceID) {
		if (workerNodeMap.containsKey(resourceID)) {
			stopWorker(workerNodeMap.get(resourceID));
		}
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

	@VisibleForTesting
	private static ResourceID getContainerResourceId(Container container) {
		return new ResourceID(container.getId().toString(), container.getNodeId().toString());
	}

	private Map<Priority, List<Container>> groupContainerByPriority(List<Container> containers) {
		return containers.stream().collect(Collectors.groupingBy(Container::getPriority));
	}

	private void checkInitialized() {
		Preconditions.checkState(taskExecutorProcessSpecContainerResourcePriorityAdapter != null,
			"YarnResourceManager not initialized.");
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
		for (Map.Entry<WorkerResourceSpec, Integer> entry : getRequiredResources().entrySet()) {
			final WorkerResourceSpec workerResourceSpec = entry.getKey();
			final int requiredCount = entry.getValue();

			while (requiredCount > getNumPendingWorkersFor(workerResourceSpec)) {
				requestYarnContainer(workerResourceSpec, null, 1);
			}
		}
	}

	private boolean isRequiredMoreThanPending() {
		final int requiredTaskManagers = getNumberRequiredTaskManagers();
		return requiredTaskManagers > getNumPendingWorkersFor(defaultWorkerResourceSpec);
	}

	@Override
	protected void preRequestContainerIfRequired(final ResourceID completedResourceId) {
		// If pending container is allocated fail, allocate another one. This hardly happen.
		if (isRequiredMoreThanPending()) {
			requestYarnContainer(defaultWorkerResourceSpec, null, 1);
			log.warn("Required taskmanagers are more than pending taskmanagers");
			return;
		}

		if (preRequestContainers < maxPreRequestContainers) {
			if (hasRunningJob(completedResourceId)) {
				++preRequestContainers;
				++pendingPreRequestContainers;
				log.info("Request yarn container in advance. preRequestContainers is {}, limit is {}",
					preRequestContainers, maxPreRequestContainers);
				requestYarnContainer(defaultWorkerResourceSpec, null, 1);
			} else {
				log.debug("No job is running in {}. No need to preRequest container", completedResourceId);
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

	private void requestYarnContainer(WorkerResourceSpec workerResourceSpec, Map<String, Object> extraInfo, int number) {
		if (number <= 0) {
			log.warn("Unexpected container request number: {}.", number);
			return;
		}

		final TaskExecutorProcessSpec taskExecutorProcessSpec =
			TaskExecutorProcessUtils.processSpecFromWorkerResourceSpec(flinkConfig, workerResourceSpec);

		int numPendingWorkers = 0;
		for (int i = 0; i < number; ++i) {
			updateBlacklist(extraInfo);
			numPendingWorkers = notifyNewWorkerRequested(workerResourceSpec);
		}
		log.info(
			"Requesting {} new workers with resource spec {}, current pending count: {}.",
			number,
			workerResourceSpec,
			numPendingWorkers);

		for (CompletableFuture<YarnWorkerNode> requestResourceFuture:
			requestResourceInternal(taskExecutorProcessSpec, extraInfo, number)) {
			FutureUtils.assertNoException(
				requestResourceFuture.handle(
					(worker, exception) -> {
						final int count = notifyNewWorkerAllocated(workerResourceSpec);
						if (exception != null) {
							log.warn(
								"Failed requesting worker with resource spec {}, current pending count: {}",
								workerResourceSpec,
								count,
								exception);
						} else {
							final ResourceID resourceId = worker.getResourceID();
							workerNodeMap.put(resourceId, worker);
							log.info(
								"Requested worker {} with resource spec {}, current pending count: {}",
								resourceId.getStringWithMetadata(),
								workerResourceSpec,
								count);
						}
						return null;
					}));
		}
	}

	private List<CompletableFuture<YarnWorkerNode>> requestResourceInternal(TaskExecutorProcessSpec taskExecutorProcessSpec, Map<String, Object> extraInfo, int number) {
		checkInitialized();

		final Optional<TaskExecutorProcessSpecContainerResourcePriorityAdapter.PriorityAndResource> priorityAndResourceOpt =
			taskExecutorProcessSpecContainerResourcePriorityAdapter.getPriorityAndResource(taskExecutorProcessSpec, extraInfo);

		if (!priorityAndResourceOpt.isPresent()) {
			final CompletableFuture<YarnWorkerNode> requestResourceFuture = new CompletableFuture<>();
			requestResourceFuture.completeExceptionally(
				new ResourceManagerException(
					String.format(
						"Could not compute the container Resource from the given TaskExecutorProcessSpec %s. "
							+ "This usually indicates the requested resource is larger than Yarn's max container resource limit.",
						taskExecutorProcessSpec)));
			return Collections.singletonList(requestResourceFuture);
		} else {
			final Priority priority = priorityAndResourceOpt.get().getPriority();
			final Resource resource = priorityAndResourceOpt.get().getResource();

			List<AMRMClient.ContainerRequest> containerRequestList = new ArrayList<>();
			for (int i = 0; i < number; ++i) {
				containerRequestList.add(getContainerRequest(resource, priority));
			}

			// Make the batch-add operation fast enough which will not be interrupted by yarn's heartbeat.
			for (int i = 0; i < number; ++i) {
				resourceManagerClient.addContainerRequest(containerRequestList.get(i));
			}

			final List<CompletableFuture<YarnWorkerNode>> futures = new ArrayList<>();
			for (int i = 0; i < number; ++i) {
				final CompletableFuture<YarnWorkerNode> requestResourceFuture = new CompletableFuture<>();
				futures.add(requestResourceFuture);
				requestResourceFutures.computeIfAbsent(taskExecutorProcessSpec, ignore -> new LinkedList<>()).add(requestResourceFuture);
			}

			// make sure we transmit the request fast and receive fast news of granted allocations
			resourceManagerClient.setHeartbeatInterval(containerRequestHeartbeatIntervalMillis);

			log.info(
				"Requesting new TaskExecutor container with resource {}, priority {}, number {}.",
				taskExecutorProcessSpec,
				priority,
				number);

			return futures;
		}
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
	AMRMClient.ContainerRequest getContainerRequest(Resource containerResource, Priority priority) {
		return new AMRMClient.ContainerRequest(
			containerResource,
			null,
			null,
			priority);
	}

	private ContainerLaunchContext createTaskExecutorLaunchContext(
		String containerId,
		String host,
		TaskExecutorProcessSpec taskExecutorProcessSpec) throws Exception {

		// init the ContainerLaunchContext
		final String currDir = env.get(ApplicationConstants.Environment.PWD.key());

		final Configuration taskManagerConfig = BootstrapTools.cloneConfiguration(flinkConfig);

		final String taskManagerDynamicProperties =
			BootstrapTools.getDynamicPropertiesAsString(flinkClientConfig, taskManagerConfig);

		log.debug("TaskManager configuration: {}", taskManagerConfig);

		final ContaineredTaskManagerParameters taskManagerParameters =
				ContaineredTaskManagerParameters.create(taskManagerConfig, taskExecutorProcessSpec);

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

		//a switch config decide whether to call kws logic
		String kwsEnable = env.get("SWITCH_KWS_ENABLE");
		if (kwsEnable != null && kwsEnable.equals("true")) {
			taskExecutorLaunchContext.getEnvironment()
				.put("KWS_SERVICE_CREDENTIAL", getKWSCredentail(flinkConfig, host));
		}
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
	public void reportBlackNode(@Nonnull BlackNode node) {
		if (node.isTotalBad()
			|| blacklist.isOffline(node.getHostName(), false)
			|| YarnUtils.isYarnBlackNode(node.getHostName(), yarnConfig, yarnBlackNodeTimeout)) {
			reportBlackNodeAndKillContainers(node);
		} else {
			log.info("Received blackNode {}", node);
			blacklist.reportAndUpdatePendingBlacklist(node);
			checkBadContainer(node);
		}
		jobManagerRegistrations.values().forEach(jobManagerRegistration ->
			jobManagerRegistration.getJobManagerGateway()
				.updateBlacklistInfo(new HashMap<>(blacklist.getPendingBlacklist()), new HashMap<>(blacklist.getAddedBlacklist())));
	}

	private void checkBadContainer(@Nonnull BlackNode node) {
		String hostName = node.getHostName();
		ResourceID containerId = node.getContainerId();
		if (blacklist.isBadContainer(hostName, containerId) && workerNodeMap.get(containerId) != null) {
			log.warn("{}'s {} is bad. Kill it at once.", hostName, containerId);
			closeTaskManagerConnection(containerId,
				new FlinkException("Need to add host " + hostName + "(" + containerId + ") to the blacklist.",
					node.getOriginalThrowable()));
			blacklist.cleanBadContainer(hostName, containerId);
		}
	}

	private void reportBlackNodeAndKillContainers(@Nonnull BlackNode node) {
		List<ResourceID> resourceIDList = getResourceIDs(node.getHostName());
		log.info("Add node {} to blacklist and kill all containers {} on it", node.getHostName(), resourceIDList);

		blacklist.reportAndUpdateNormalBlacklist(node);
		for (ResourceID blackNodeResourceId: resourceIDList) {
			closeTaskManagerConnection(blackNodeResourceId,
				new FlinkException("Kill " + blackNodeResourceId + "  in black node " + node.getHostName()));
		}
	}

	private List<ResourceID> getResourceIDs(String hostName) {
		List<ResourceID> hostResourceIDs = new ArrayList<>();
		for (Map.Entry<ResourceID, YarnWorkerNode> entry: workerNodeMap.entrySet()) {
			if (hostName.equals(entry.getValue().getContainer().getNodeId().getHost())) {
				hostResourceIDs.add(entry.getKey());
			}
		}
		return hostResourceIDs;
	}

	private String processContainerStatus(ContainerStatus containerStatus, String diagnostics) {
		int exitCode = containerStatus.getExitStatus();
		diagnostics += ",container exitCode:" + exitCode;
		switch (exitCode) {
			case -100:
				diagnostics += ",AM主动回收container导致退出";
				break;
			case -101:
				diagnostics += ",磁盘损坏导致container退出";
				break;
			case -102:
				diagnostics += ",队列资源紧张container被高优任务抢占导致退出";
				break;
			case -103:
				diagnostics += ",container所占虚拟内存超限导致退出";
				break;
			case -104:
				diagnostics += ",container所占物理内存超限导致退出";
				break;
			case -107:
				diagnostics += ",APP已经结束残留container被清理退出";
				break;
			case -108:
				diagnostics += ",混布任务资源紧张container被回收导致退出";
				break;
			case -109:
				diagnostics += ",container data使用磁盘容量超限导致退出";
				break;
			case -110:
				diagnostics += ",container使用线程数超限导致退出";
				break;
			case -111:
				diagnostics += ",container使用fd文件句柄数超限导致退出";
				break;
			case -112:
				diagnostics += ",yarn节点故障主动下线导致退出";
				break;
			case -113:
				diagnostics += ",container使用log大小超限导致退出";
				break;
			case 137:
				diagnostics += ",container进程使用物理内存超限被kill导致退出";
				break;
			case 143:
				diagnostics += ",container进程被异常kill导致退出";
				break;
			default:
				break;
		}
		diagnostics += ",详细解释参考文档：" + kwaiFlinkDocument;

		return diagnostics;
	}

	private String getKWSCredentail(Configuration configuration, String host) throws Exception {
        if (hostKwsCredential.containsKey(host)) {
            return hostKwsCredential.get(host);
        }
		String credential = "";
		try {
				String catalog = env.get("KWS_SERVICE_CATALOG");
				String sn = env.get("KWS_SERVICE_NAME");
				if (StringUtils.isEmpty(catalog) || StringUtils.isEmpty(sn)) {
					log.warn("setup kws environment, catalog or sn is empty.");
					return credential;
				}
				String platform = "FLINK";
				String ip = InetAddress.getByName(host).getHostAddress();

				//generate payload
				JsonObject jsonPayLoad = new JsonObject();
				jsonPayLoad.addProperty("catalog", catalog);
				jsonPayLoad.addProperty("sn", sn);
				jsonPayLoad.addProperty("platform", platform);
				jsonPayLoad.addProperty("ip", ip);
				String requestBody = jsonPayLoad.toString();
				String response = HttpUtil.sendPost(configuration.getString(KWS_KAUTH_ADDRESS) + getKauthRegionURL(), requestBody);
				log.debug("request kauth response:{}", response);
				credential = resolveCredential(response);
				log.debug("kws credential:{}", credential);
				hostKwsCredential.put(host, credential);
			} catch (Exception e) {
				if (configuration.get(JOB_FAST_FAIL_WHEN_KWS_CREDENTIAL_ERROR)) {
					log.error("generate kws credential env got exception", e);
					throw e;
				} else {
					log.warn("skip kws credential generate exception", e);
				}
			}
		return credential;
	}

    public String getKauthRegionURL() {
        String region = env.getOrDefault("KWS_SERVICE_REGION", CoreOptions.Region.HB1.name()).toUpperCase();
        return kwsRegionPath.getOrDefault(region, DEFAULT_REGION_KWS_PATH);
    }

	public String resolveCredential(String response) throws Exception{
		String credential = null;
		JsonObject responseJson =  new JsonParser().parse(response).getAsJsonObject();
		int responseCode = responseJson.get("code").getAsInt();
		String msg = responseJson.get("msg").getAsString();
		if (responseCode == 0) {
			credential = responseJson.get("data").getAsJsonObject().get("credential").getAsString();
		} else {
			log.warn("kauth response code is:{}, error msg:{}", responseCode, msg);
			throw new Exception("kauth response has error, code is:" + responseCode + ", error msg:" + msg);
		}
		return credential;
	}
}
