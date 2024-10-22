package org.apache.flink.yarn;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ResourceManagerOptions;
import org.apache.flink.runtime.clusterframework.types.BlackNode;
import org.apache.flink.runtime.clusterframework.types.ResourceID;

import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.util.StringUtils;
import org.apache.hadoop.yarn.client.api.AMRMClient;
import org.apache.hadoop.yarn.client.api.async.AMRMClientAsync;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * Blacklist is based on flink 1.6.2 and do some optimization.
 */
public class Blacklist {
	public static final long REPORT_MIN_INTERVAL = 3 * 1000;

	private final Logger log = LoggerFactory.getLogger(Blacklist.class);
	private static final long MIN_TO_MILL = 60 * 1000;

	private final long pendingBlackNodeExpirationTime;
	private final long blackNodeExpirationTime;
	private final int containerFailedTimesThreshold;
	private final int yarnBlacklistNum;
	private final double factor;
	private final int offlineContainerThreshold;

	private final ConcurrentHashMap<String, List<BlackNode>> pendingBlacklist = new ConcurrentHashMap<>();
	private ConcurrentHashMap<String, Long> addedBlacklist = new ConcurrentHashMap<>();

	private List<String> tmpBlacklistRemovals = new ArrayList<>();
	private List<String> tmpBlacklistAdditions = new ArrayList<>();

	public Blacklist(Configuration flinkConfig) {
		checkArgument(flinkConfig.getInteger(ResourceManagerOptions.BLACKLIST_EXPIRATION_TIME_MIN) > 0);
		checkArgument(flinkConfig.getInteger(ResourceManagerOptions.PENDING_BLACKLIST_EXPIRATION_TIME_MIN) > 0);
		checkArgument(flinkConfig.getInteger(ResourceManagerOptions.CONTAINER_FAILED_TIMES) > 0);
		checkArgument(flinkConfig.getInteger(ResourceManagerOptions.YARN_BLACKLIST_NUM) > 0);
		checkArgument(flinkConfig.getDouble(ResourceManagerOptions.CONTAINER_FAILED_TIMES_FACTOR) > 0);

		this.pendingBlackNodeExpirationTime = MIN_TO_MILL * flinkConfig.getInteger(
			ResourceManagerOptions.PENDING_BLACKLIST_EXPIRATION_TIME_MIN);
		this.blackNodeExpirationTime = MIN_TO_MILL * flinkConfig.getInteger(
			ResourceManagerOptions.BLACKLIST_EXPIRATION_TIME_MIN);
		this.containerFailedTimesThreshold = flinkConfig.getInteger(
			ResourceManagerOptions.CONTAINER_FAILED_TIMES);
		this.yarnBlacklistNum = flinkConfig.getInteger(ResourceManagerOptions.YARN_BLACKLIST_NUM);
		this.factor = flinkConfig.getDouble(ResourceManagerOptions.CONTAINER_FAILED_TIMES_FACTOR);
		this.offlineContainerThreshold = flinkConfig.getInteger(ResourceManagerOptions.OFFLINE_CONTAINER_THRESHOLD);

		init(flinkConfig.getString(ResourceManagerOptions.TEMPORARY_BLACK_LIST));
	}

	private void init(String blacklistStr) {
		if (!StringUtils.isNullOrWhitespaceOnly(blacklistStr)) {
			String[] blacklist = blacklistStr.split(",");
			checkArgument(blacklist.length <= yarnBlacklistNum,
				"The temporary blacklist's size is bigger than limited. Please modify "
					+ ResourceManagerOptions.TEMPORARY_BLACK_LIST.key() + " or "
					+ ResourceManagerOptions.YARN_BLACKLIST_NUM.key());
			for (String blackNode: blacklist) {
				reportAndUpdateNormalBlacklist(new BlackNode(blackNode.trim(), null, null));
			}
		}
	}

	// Add node multi times to make it the actual blackNode.
	public void reportAndUpdateNormalBlacklist(BlackNode node) {
		long currentTime = System.currentTimeMillis();
		for (int i = 0; i < containerFailedTimesThreshold; ++i) {
			reportPendingBlackNode(node);
		}
		updatePendingBlacklist(currentTime);
	}

	public void reportAndUpdatePendingBlacklist(@Nonnull BlackNode node) {
		long currentTime = System.currentTimeMillis();

		if (isReportTooFrequently(pendingBlacklist.get(node.getHostName()), currentTime)) {
			log.warn("Report blackNode {} too frequently. Maybe report repeatedly.", node);
			return;
		}

		reportPendingBlackNode(node);
		updatePendingBlacklist(currentTime);
	}

	private void reportPendingBlackNode(@Nonnull BlackNode node) {
		String hostName = node.getHostName();

		if (!pendingBlacklist.containsKey(hostName)) {
			pendingBlacklist.put(hostName, new ArrayList<>());
		}
		pendingBlacklist.get(hostName).add(node);
	}

	public void initBlacklistFromPrevious(Map<String, Long> addedBlacklist, Map<String, List<BlackNode>> pendingBlacklist) {
		log.info("Initializing blacklist from previous blacklist. addedBlacklist {} pendingBlacklist {}", addedBlacklist, pendingBlacklist);
		this.addedBlacklist.putAll(addedBlacklist);
		this.pendingBlacklist.putAll(pendingBlacklist);
	}

	private boolean isReportTooFrequently(List<BlackNode> blackNodeList, long currentTime) {
		return blackNodeList != null
			&& currentTime - blackNodeList.get(blackNodeList.size() - 1).getTimestamp() < REPORT_MIN_INTERVAL;
	}

	public void updateYarnBlackList(AMRMClientAsync<AMRMClient.ContainerRequest> resourceManagerClient) {
		long currentTime = System.currentTimeMillis();
		updatePendingBlacklist(currentTime);

		List<String> normalBlacklist = getNormalBlacklist();
		List<String> blacklistRemovals = getBlacklistRemovals(normalBlacklist, currentTime);
		List<String> blacklistAdditions = getBlacklistAdditions(normalBlacklist, blacklistRemovals.size());

		handleTmpBlacklist(blacklistAdditions, blacklistRemovals);

		if (blacklistAdditions.size() != 0 || blacklistRemovals.size() != 0) {
			log.info("Blacklist additions are {}. removals are {}", blacklistAdditions, blacklistRemovals);
			resourceManagerClient.updateBlacklist(blacklistAdditions, blacklistRemovals);

			removePendingBlacklist(blacklistAdditions);
			updateAddedBlacklist(blacklistAdditions, blacklistRemovals, currentTime);
			log.info("Final addedBlacklist is {}, pendingBlacklist is {}", addedBlacklist, pendingBlacklist);
		}
	}

	private void handleTmpBlacklist(List<String> blacklistAdditions, List<String> blacklistRemovals) {
		tmpBlacklistRemovals.removeAll(blacklistAdditions);
		blacklistRemovals.removeAll(tmpBlacklistAdditions);

		blacklistAdditions.addAll(tmpBlacklistAdditions);
		blacklistRemovals.addAll(tmpBlacklistRemovals);
	}

	private List<String> getNormalBlacklist() {
		List<String> normalBlacklist = new ArrayList<>();
		for (Map.Entry<String, List<BlackNode>> entry: pendingBlacklist.entrySet()) {
			if (entry.getValue().size() >= containerFailedTimesThreshold) {
				normalBlacklist.add(entry.getKey());
			}
		}
		return normalBlacklist;
	}

	private List<String> getBlacklistRemovals(List<String> normalBlacklist, long currentTime) {
		List<String> blacklistRemovals = new ArrayList<>();
		for (Map.Entry<String, Long> entry: addedBlacklist.entrySet()) {
			if (currentTime - entry.getValue() >= blackNodeExpirationTime) {
				blacklistRemovals.add(entry.getKey());
			}
		}
		blacklistRemovals.removeAll(normalBlacklist);
		return blacklistRemovals;
	}

	private List<String> getBlacklistAdditions(List<String> normalBlacklist, int blacklistRemovalNum) {
		int additionSize = yarnBlacklistNum - (addedBlacklist.size() - blacklistRemovalNum);
		if (additionSize > 0) {
			return normalBlacklist.subList(0, Math.min(additionSize, normalBlacklist.size()));
		} else {
			log.error("Unexpected additionSize {}. The yarnBlacklistNum is {}, addedBlacklistNum is {}, " +
				"blacklistRemovalNum is {}.", additionSize, yarnBlacklistNum, addedBlacklist.size(), blacklistRemovalNum);
			return new ArrayList<>();
		}
	}

	private void removePendingBlacklist(List<String> blacklist) {
		for (String blackNode: blacklist) {
			pendingBlacklist.remove(blackNode);
		}
	}

	private void updateAddedBlacklist(List<String> blacklistAdditions, List<String> blacklistRemovals,
									long currentTime) {
		for (String blackNode: blacklistAdditions) {
			addedBlacklist.put(blackNode, currentTime);
		}
		for (String blackNode: blacklistRemovals) {
			addedBlacklist.remove(blackNode);
		}
	}

	private void updatePendingBlacklist(long currentTime) {
		Iterator<Map.Entry<String, List<BlackNode>>> entryIter = pendingBlacklist.entrySet().iterator();
		while (entryIter.hasNext()) {
			updatePendingBlackNode(entryIter, currentTime);
		}
		if (!pendingBlacklist.isEmpty()) {
			log.info("Updated pendingBlacklist is {}", pendingBlacklist);
		}
	}

	private void updatePendingBlackNode(Iterator<Map.Entry<String, List<BlackNode>>> entryIter, long currentTime) {
		Map.Entry<String, List<BlackNode>> entry = entryIter.next();

		List<BlackNode> blackNodeList = entry.getValue();
		Iterator<BlackNode> timeIter = blackNodeList.iterator();
		while (timeIter.hasNext()) {
			if (currentTime - timeIter.next().getTimestamp() >= pendingBlackNodeExpirationTime) {
				timeIter.remove();
			} else {
				break;
			}
		}

		if (blackNodeList.isEmpty()) {
			entryIter.remove();
		}
	}

	public boolean isBadContainer(String hostName, ResourceID containerId) {
		if (containerId == null) {
			return false;
		}
		int number = 0;
		for (BlackNode blackNode: pendingBlacklist.get(hostName)) {
			if (containerId.equals(blackNode.getContainerId())) {
				++number;
			}
		}
		return number >= containerFailedTimesThreshold * factor;
	}

	public boolean isOffline(String hostName, boolean reported) {
		int reportedNum = 0;
		if (pendingBlacklist.containsKey(hostName)) {
			reportedNum += pendingBlacklist.get(hostName).size();
		}
		if (addedBlacklist.containsKey(hostName)) {
			reportedNum += containerFailedTimesThreshold;
		}
		if (!reported) {
			++reportedNum;
		}
		log.info("ljg reported number is {}.", reportedNum);
		return reportedNum >= offlineContainerThreshold;
	}

	public void cleanBadContainer(String hostName, ResourceID containerId) {
		List<BlackNode> blackNodeList = pendingBlacklist.get(hostName);
		if (blackNodeList == null) {
			return;
		}
		for (int index = 0; index < blackNodeList.size(); ++index) {
			BlackNode node = blackNodeList.get(index);
			if (containerId.equals(node.getContainerId())) {
				blackNodeList.set(index, new BlackNode(node.getHostName(), null, node.getTimestamp()));
			}
		}
	}

	public ConcurrentHashMap<String, List<BlackNode>> getPendingBlacklist() {
		return pendingBlacklist;
	}

	public ConcurrentHashMap<String, Long> getAddedBlacklist() {
		return addedBlacklist;
	}

	public long getPendingBlackNodeExpirationTime() {
		return pendingBlackNodeExpirationTime;
	}

	public long getBlackNodeExpirationTime() {
		return blackNodeExpirationTime;
	}

	public int getContainerFailedTimesThreshold() {
		return containerFailedTimesThreshold;
	}

	public int getYarnBlacklistNum() {
		return yarnBlacklistNum;
	}

	public double getFactor() {
		return factor;
	}

	@VisibleForTesting
	public void setAddedBlacklist(ConcurrentHashMap<String, Long> addedBlacklist) {
		this.addedBlacklist = addedBlacklist;
	}

	public void updateTmpBlacklist(List<String> tmpBlacklistAdditions, List<String> tmpBlacklistRemovals) {
		this.tmpBlacklistAdditions = tmpBlacklistAdditions != null ? tmpBlacklistAdditions : new ArrayList<>();
		this.tmpBlacklistRemovals = tmpBlacklistRemovals != null ? tmpBlacklistRemovals : new ArrayList<>();
	}
}
