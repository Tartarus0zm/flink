package org.apache.flink.yarn;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ResourceManagerOptions;
import org.apache.flink.runtime.clusterframework.types.BlackNode;
import org.apache.flink.runtime.clusterframework.types.ResourceID;

import org.apache.hadoop.yarn.client.api.async.AMRMClientAsync;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import static org.hamcrest.collection.IsIterableContainingInAnyOrder.containsInAnyOrder;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * test Blacklist.
 */
public class BlacklistTest {
	private Configuration flinkConfig;

	@Before
	public void setUp() throws Exception {
		flinkConfig = new Configuration();
		flinkConfig.setInteger(ResourceManagerOptions.BLACKLIST_EXPIRATION_TIME_MIN, 3);
		flinkConfig.setInteger(ResourceManagerOptions.PENDING_BLACKLIST_EXPIRATION_TIME_MIN, 10);
		flinkConfig.setInteger(ResourceManagerOptions.CONTAINER_FAILED_TIMES, 2);
		flinkConfig.setInteger(ResourceManagerOptions.YARN_BLACKLIST_NUM, 1);
		flinkConfig.setDouble(ResourceManagerOptions.CONTAINER_FAILED_TIMES_FACTOR, 1.5);
	}

	@Test
	public void testReportAndUpdatePendingBlacklistSuccess() {
		Blacklist blacklist = new Blacklist(flinkConfig);
		BlackNode blackNode = new BlackNode("host", null, null);
		blacklist.reportAndUpdatePendingBlacklist(blackNode);

		ConcurrentHashMap<String, List<BlackNode>> expectPendingBlacklist = new ConcurrentHashMap<>();
		expectPendingBlacklist.put("host", new ArrayList<>());
		expectPendingBlacklist.get("host").add(blackNode);

		assertEquals(expectPendingBlacklist, blacklist.getPendingBlacklist());
	}

	@Test
	public void testReportAndUpdatePendingBlacklistOnlyOnceIfTooFrequently() {
		Blacklist blacklist = new Blacklist(flinkConfig);
		BlackNode blackNode0 = new BlackNode("host", null, null);
		BlackNode blackNode1 = new BlackNode("host", null, null);
		blacklist.reportAndUpdatePendingBlacklist(blackNode0);
		blacklist.reportAndUpdatePendingBlacklist(blackNode1);

		ConcurrentHashMap<String, List<BlackNode>> expectPendingBlacklist = new ConcurrentHashMap<>();
		expectPendingBlacklist.put("host", new ArrayList<>());
		expectPendingBlacklist.get("host").add(blackNode0);

		assertEquals(expectPendingBlacklist, blacklist.getPendingBlacklist());
	}

	@Test
	public void testReportAndUpdatePendingBlacklistSuccessWithExpiredNode() {
		Blacklist blacklist = new Blacklist(flinkConfig);

		long currentTime = System.currentTimeMillis();
		long expiredTime = currentTime - blacklist.getPendingBlackNodeExpirationTime();
		long validTime = expiredTime + 10 * 1000;

		BlackNode blackNode0 = new BlackNode("host", null, expiredTime);
		BlackNode blackNode1 = new BlackNode("host", null, validTime);
		BlackNode blackNode2 = new BlackNode("host", null, currentTime);

		blacklist.reportAndUpdatePendingBlacklist(blackNode0);
		blacklist.reportAndUpdatePendingBlacklist(blackNode1);
		blacklist.reportAndUpdatePendingBlacklist(blackNode2);

		ConcurrentHashMap<String, List<BlackNode>> expectPendingBlacklist = new ConcurrentHashMap<>();
		expectPendingBlacklist.put("host", new ArrayList<>());
		expectPendingBlacklist.get("host").add(blackNode1);
		expectPendingBlacklist.get("host").add(blackNode2);

		assertEquals(expectPendingBlacklist, blacklist.getPendingBlacklist());
	}

	@Test
	public void testUpdateYarnBlackListSuccess() {
		Blacklist blacklist = new Blacklist(flinkConfig);

		long currentTime = System.currentTimeMillis();
		BlackNode blackNode0 = new BlackNode("host", null,
			currentTime - Blacklist.REPORT_MIN_INTERVAL);
		BlackNode blackNode1 = new BlackNode("host", null, currentTime);

		assertEquals(2, blacklist.getContainerFailedTimesThreshold());
		blacklist.reportAndUpdatePendingBlacklist(blackNode0);
		blacklist.reportAndUpdatePendingBlacklist(blackNode1);

		blacklist.updateYarnBlackList(mock(AMRMClientAsync.class));
		assertEquals(Collections.singletonList("host"), new ArrayList<>(blacklist.getAddedBlacklist().keySet()));
	}

	@Test
	public void testNoUpdateYarnBlackList() {
		Blacklist blacklist = new Blacklist(flinkConfig);

		long currentTime = System.currentTimeMillis();
		BlackNode blackNode = new BlackNode("host", null, currentTime);

		assertEquals(2, blacklist.getContainerFailedTimesThreshold());
		blacklist.reportAndUpdatePendingBlacklist(blackNode);

		blacklist.updateYarnBlackList(mock(AMRMClientAsync.class));
		assertEquals(0, blacklist.getAddedBlacklist().size());
	}

	@Test
	public void testUpdateYarnBlackListSuccessWhenYarnBlacklistNumIsOne() {
		flinkConfig.setInteger(ResourceManagerOptions.YARN_BLACKLIST_NUM, 1);
		setYarnBlacklistNumAndUpdateYarnBlackList(flinkConfig);
	}

	@Test
	public void testUpdateYarnBlackListSuccessWhenYarnBlacklistNumIsTwo() {
		flinkConfig.setInteger(ResourceManagerOptions.YARN_BLACKLIST_NUM, 2);
		setYarnBlacklistNumAndUpdateYarnBlackList(flinkConfig);
	}

	private void setYarnBlacklistNumAndUpdateYarnBlackList(Configuration flinkConfig) {
		Blacklist blacklist = new Blacklist(flinkConfig);

		long currentTime = System.currentTimeMillis();
		BlackNode blackNode00 = new BlackNode("host0", null,
			currentTime - Blacklist.REPORT_MIN_INTERVAL);
		BlackNode blackNode01 = new BlackNode("host0", null, currentTime);
		BlackNode blackNode10 = new BlackNode("host1", null,
			currentTime - Blacklist.REPORT_MIN_INTERVAL);
		BlackNode blackNode11 = new BlackNode("host1", null, currentTime);
		BlackNode blackNode20 = new BlackNode("host2", null,
			currentTime - Blacklist.REPORT_MIN_INTERVAL);
		BlackNode blackNode21 = new BlackNode("host2", null, currentTime);

		blacklist.reportAndUpdatePendingBlacklist(blackNode00);
		blacklist.reportAndUpdatePendingBlacklist(blackNode01);
		blacklist.reportAndUpdatePendingBlacklist(blackNode10);
		blacklist.reportAndUpdatePendingBlacklist(blackNode11);
		blacklist.reportAndUpdatePendingBlacklist(blackNode20);
		blacklist.reportAndUpdatePendingBlacklist(blackNode21);

		blacklist.updateYarnBlackList(mock(AMRMClientAsync.class));

		assertEquals(blacklist.getYarnBlacklistNum(), blacklist.getAddedBlacklist().size());
	}

	@Test
	public void testUpdateYarnBlackListSuccessWithRemovals() {
		flinkConfig.setInteger(ResourceManagerOptions.YARN_BLACKLIST_NUM, 3);
		Blacklist blacklist = new Blacklist(flinkConfig);
		long currentTime = System.currentTimeMillis();
		long expiredTime = currentTime - blacklist.getBlackNodeExpirationTime();
		long validTime = expiredTime + 10 * 1000;

		ConcurrentHashMap<String, Long> addedBlacklist = new ConcurrentHashMap<>();
		addedBlacklist.put("host0", expiredTime);
		addedBlacklist.put("host1", validTime);
		addedBlacklist.put("host2", currentTime);
		blacklist.setAddedBlacklist(addedBlacklist);

		blacklist.updateYarnBlackList(mock(AMRMClientAsync.class));

		assertThat(Arrays.asList("host1", "host2"),
			containsInAnyOrder(blacklist.getAddedBlacklist().keySet().toArray()));
	}

	@Test
	public void testUpdateYarnBlackListSuccessWithRemovalsAndAdditionsMix() {
		flinkConfig.setInteger(ResourceManagerOptions.YARN_BLACKLIST_NUM, 5);
		Blacklist blacklist = new Blacklist(flinkConfig);
		long currentTime = System.currentTimeMillis();
		long expiredTime = currentTime - blacklist.getBlackNodeExpirationTime();
		long validTime = expiredTime + 10 * 1000;

		ConcurrentHashMap<String, Long> addedBlacklist = new ConcurrentHashMap<>();
		addedBlacklist.put("host0", expiredTime - 2);
		addedBlacklist.put("host1", expiredTime - 1);
		addedBlacklist.put("host2", expiredTime);
		addedBlacklist.put("host3", validTime);
		addedBlacklist.put("host4", currentTime);
		blacklist.setAddedBlacklist(addedBlacklist);

		BlackNode blackNode00 = new BlackNode("host0", null,
			currentTime - blacklist.REPORT_MIN_INTERVAL);
		BlackNode blackNode01 = new BlackNode("host0", null, currentTime);
		blacklist.reportAndUpdatePendingBlacklist(blackNode00);
		blacklist.reportAndUpdatePendingBlacklist(blackNode01);
		BlackNode blackNode50 = new BlackNode("host5", null,
			currentTime - blacklist.REPORT_MIN_INTERVAL);
		BlackNode blackNode51 = new BlackNode("host5", null, currentTime);
		blacklist.reportAndUpdatePendingBlacklist(blackNode50);
		blacklist.reportAndUpdatePendingBlacklist(blackNode51);

		blacklist.updateYarnBlackList(mock(AMRMClientAsync.class));

		assertThat(Arrays.asList("host0", "host3", "host4", "host5"),
			containsInAnyOrder(blacklist.getAddedBlacklist().keySet().toArray()));
	}

	@Test
	public void testIsNotBadContainer() {
		Blacklist blacklist = new Blacklist(flinkConfig);
		assertEquals(3, blacklist.getContainerFailedTimesThreshold() * blacklist.getFactor(), 0);

		long currentTime = System.currentTimeMillis();
		ResourceID containerId = new ResourceID("containerId");
		blacklist.reportAndUpdatePendingBlacklist(new BlackNode("host", containerId,
			currentTime - blacklist.REPORT_MIN_INTERVAL));
		blacklist.reportAndUpdatePendingBlacklist(new BlackNode("host", containerId, currentTime));

		assertFalse(blacklist.isBadContainer("host", containerId));
	}

	@Test
	public void testIsBadContainer() {
		Blacklist blacklist = new Blacklist(flinkConfig);
		assertEquals(3, blacklist.getContainerFailedTimesThreshold() * blacklist.getFactor(), 0);

		String hostName = "host";
		ResourceID containerId = new ResourceID("containerId");
		createBadContainer(blacklist, hostName, containerId);
		assertTrue(blacklist.isBadContainer("host", containerId));
	}

	@Test
	public void testCleanBadContainer() {
		Blacklist blacklist = new Blacklist(flinkConfig);
		assertEquals(3, blacklist.getContainerFailedTimesThreshold() * blacklist.getFactor(), 0);

		String hostName = "host";
		ResourceID containerId = new ResourceID("containerId");
		createBadContainer(blacklist, hostName, containerId);
		assertTrue(blacklist.isBadContainer("host", containerId));

		blacklist.cleanBadContainer(hostName, containerId);
		for (int index = 0; index < 3; ++index) {
			assertNull(blacklist.getPendingBlacklist().get(hostName).get(index).getContainerId());
		}
	}

	private void createBadContainer(Blacklist blacklist, String hostName, ResourceID containerId) {
		long currentTime = System.currentTimeMillis();
		blacklist.reportAndUpdatePendingBlacklist(new BlackNode("host", containerId,
			currentTime - blacklist.REPORT_MIN_INTERVAL * 2));
		blacklist.reportAndUpdatePendingBlacklist(new BlackNode("host", containerId,
			currentTime - blacklist.REPORT_MIN_INTERVAL));
		blacklist.reportAndUpdatePendingBlacklist(new BlackNode("host", containerId, currentTime));
	}
}
