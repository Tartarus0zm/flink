package org.apache.flink.yarn;

import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Test for YarnUtils.
 */
public class YarnUtilsTest {
	@Test
	public void testIsBlackNode() {
		String blacklist = "{\n" +
			"    \"42\": [\n" +
			"        {\n" +
			"			 \"blackTime\": \"2021-01-14 00:00:00\",\n" +
			"            \"blackType\": 42,\n" +
			"            \"nodeId\": \"bjlt-h9411.sy:8041\",\n" +
			"            \"reason\": \"sda io util > 90.0 in 360 second;\",\n" +
			"            \"source\": \"Ambari_DiskUtil\"\n" +
			"        },\n" +
			"        {\n" +
			"			 \"blackTime\": \"2021-01-13 23:59:59\",\n" +
			"            \"blackType\": 42,\n" +
			"            \"nodeId\": \"bjlt-h9939.sy:8041\",\n" +
			"            \"reason\": \"sda io util > 90.0 in 360 second;\",\n" +
			"            \"source\": \"Ambari_DiskUtil\"\n" +
			"        },\n" +
			"        {\n" +
			"            \"blackType\": 42,\n" +
			"            \"nodeId\": \"bjlt-h8497.sy:8041\",\n" +
			"            \"reason\": \"sda io util > 90.0 in 360 second;\",\n" +
			"            \"source\": \"Ambari_DiskUtil\"\n" +
			"        }\n" +
			"    ]" +
			"}";
		// curTime is 2021-01-14 00:10:00 which equals 1610554200000L.
		assertTrue(YarnUtils.isBlackNode("bjlt-h9411.sy", blacklist, 1610554200000L, 10 * 60_000));
		assertFalse(YarnUtils.isBlackNode("bjlt-h9939.sy", blacklist, 1610554200000L, 10 * 60_000));
		assertFalse(YarnUtils.isBlackNode("bjlt-h8497.sy", blacklist, 1610554200000L, 10 * 60_000));
	}
}
