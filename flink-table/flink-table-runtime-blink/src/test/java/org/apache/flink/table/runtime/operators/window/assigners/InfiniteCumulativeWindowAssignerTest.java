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

package org.apache.flink.table.runtime.operators.window.assigners;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.GenericRow;
import org.apache.flink.table.runtime.operators.window.TimeWindow;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;

import java.time.Duration;

import static org.apache.flink.table.runtime.operators.window.WindowTestUtils.timeWindow;
import static org.hamcrest.Matchers.contains;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

/**
 * Tests for {@link InfiniteCumulativeWindowAssigner}.
 */
public class InfiniteCumulativeWindowAssignerTest {

	private static final BaseRow ELEMENT = GenericRow.of("String");

	@Rule
	public ExpectedException thrown = ExpectedException.none();

	@SuppressWarnings("unchecked")
	@Test
	public void testAssignWindows() {
		thrown.expect(UnsupportedOperationException.class);
		thrown.expectMessage("Does not support assign windows in Infinite cumulate window assigner");
		InfiniteCumulativeWindowAssigner assigner = InfiniteCumulativeWindowAssigner.of(Duration.ofMillis(1000));
		assigner.assignWindows(ELEMENT, 0L);
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testWindowAssignment() {
		InfiniteCumulativeWindowAssigner assigner = InfiniteCumulativeWindowAssigner.of(Duration.ofMillis(1000));
		// test pane
		assertEquals(new TimeWindow(0, 1000), assigner.assignPane(ELEMENT, 0L));
		assertEquals(new TimeWindow(4000, 5000), assigner.assignPane(ELEMENT, 4999L));
		assertEquals(new TimeWindow(2000, 3000), assigner.assignPane(ELEMENT, 2000));
		assertEquals(new TimeWindow(5000, 6000), assigner.assignPane(ELEMENT, 5000L));

		assertThat(
			assigner.splitIntoPanes(new TimeWindow(0, 5000)),
			contains(
				timeWindow(0, 1000),
				timeWindow(1000, 2000),
				timeWindow(2000, 3000),
				timeWindow(3000, 4000),
				timeWindow(4000, 5000)));

		assertThat(
			assigner.splitIntoPanes(new TimeWindow(5000, 8000)),
			contains(
				timeWindow(5000, 6000),
				timeWindow(6000, 7000),
				timeWindow(7000, 8000)));

		// test getFirstNotLateAssignedWindow
		assertEquals(new TimeWindow(0, 2000), assigner.getFirstNotLateAssignedWindow(100L, 1000L));
		assertEquals(new TimeWindow(0, 6000), assigner.getFirstNotLateAssignedWindow(5099L, 5100L));
		assertEquals(new TimeWindow(0, 4000), assigner.getFirstNotLateAssignedWindow(2100L, 3000L));
		assertEquals(new TimeWindow(0, 7000), assigner.getFirstNotLateAssignedWindow(5100L, 6000L));

		// test getNextWindow
		assertEquals(new TimeWindow(0, 6000), assigner.getNextWindow(new TimeWindow(0, 5000)));
		assertEquals(new TimeWindow(0, 4000), assigner.getNextWindow(new TimeWindow(0, 3000)));
		assertEquals(new TimeWindow(0, 9000), assigner.getNextWindow(new TimeWindow(0, 8000)));

		// test getLastWindow
		assertEquals(new TimeWindow(0, Long.MAX_VALUE), assigner.getLastWindow(new TimeWindow(4000, 5000)));
		assertEquals(new TimeWindow(0, Long.MAX_VALUE), assigner.getLastWindow(new TimeWindow(2000, 3000)));
		assertEquals(new TimeWindow(0, Long.MAX_VALUE), assigner.getLastWindow(new TimeWindow(7000, 8000)));

		// test getCompleteWindow
		assertEquals(new TimeWindow(0, Long.MAX_VALUE), assigner.getCompleteWindow(new TimeWindow(0, 5000)));
		assertEquals(new TimeWindow(0, Long.MAX_VALUE), assigner.getCompleteWindow(new TimeWindow(0, 3000)));
		assertEquals(new TimeWindow(0, Long.MAX_VALUE), assigner.getCompleteWindow(new TimeWindow(0, 8000)));

		// test getFirstPane
		assertEquals(new TimeWindow(0, 1000), assigner.getFirstPane(new TimeWindow(0, 5000)));
		assertEquals(new TimeWindow(0, 1000), assigner.getFirstPane(new TimeWindow(0, 3000)));
		assertEquals(new TimeWindow(0, 1000), assigner.getFirstPane(new TimeWindow(0, 8000)));

		// test getLastPane
		assertEquals(new TimeWindow(4000, 5000), assigner.getLastPane(new TimeWindow(0, 5000)));
		assertEquals(new TimeWindow(2000, 3000), assigner.getLastPane(new TimeWindow(0, 3000)));
		assertEquals(new TimeWindow(7000, 8000), assigner.getLastPane(new TimeWindow(0, 8000)));
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testWindowAssignmentWithOffset() {
		InfiniteCumulativeWindowAssigner assigner = InfiniteCumulativeWindowAssigner
			.of(Duration.ofMillis(1000))
			.withOffset(Duration.ofMillis(100));

		// test pane
		assertEquals(assigner.assignPane(ELEMENT, 100L), new TimeWindow(100, 1100));
		assertEquals(assigner.assignPane(ELEMENT, 5099L), new TimeWindow(4100, 5100));
		assertEquals(assigner.assignPane(ELEMENT, 2100), new TimeWindow(2100, 3100));
		assertEquals(assigner.assignPane(ELEMENT, 5100L), new TimeWindow(5100, 6100));

		assertThat(
			assigner.splitIntoPanes(new TimeWindow(100, 5100)),
			contains(
				timeWindow(100, 1100),
				timeWindow(1100, 2100),
				timeWindow(2100, 3100),
				timeWindow(3100, 4100),
				timeWindow(4100, 5100)));

		assertThat(
			assigner.splitIntoPanes(new TimeWindow(5100, 8100)),
			contains(
				timeWindow(5100, 6100),
				timeWindow(6100, 7100),
				timeWindow(7100, 8100)));

		// test getFirstNotLateAssignedWindow
		assertEquals(new TimeWindow(100, 1100), assigner.getFirstNotLateAssignedWindow(100L, 1000L));
		assertEquals(new TimeWindow(100, 6100), assigner.getFirstNotLateAssignedWindow(5099L, 5100L));
		assertEquals(new TimeWindow(100, 3100), assigner.getFirstNotLateAssignedWindow(2100L, 3000L));
		assertEquals(new TimeWindow(100, 6100), assigner.getFirstNotLateAssignedWindow(5100L, 6000L));

		// test getNextWindow
		assertEquals(new TimeWindow(100, 6100), assigner.getNextWindow(new TimeWindow(100, 5100)));
		assertEquals(new TimeWindow(100, 4100), assigner.getNextWindow(new TimeWindow(100, 3100)));
		assertEquals(new TimeWindow(100, 9100), assigner.getNextWindow(new TimeWindow(100, 8100)));

		// test getLastWindow
		assertEquals(new TimeWindow(100, Long.MAX_VALUE), assigner.getLastWindow(new TimeWindow(4100, 5100)));
		assertEquals(new TimeWindow(100, Long.MAX_VALUE), assigner.getLastWindow(new TimeWindow(2100, 3100)));
		assertEquals(new TimeWindow(100, Long.MAX_VALUE), assigner.getLastWindow(new TimeWindow(7100, 8100)));

		// test getCompleteWindow
		assertEquals(new TimeWindow(100, Long.MAX_VALUE), assigner.getCompleteWindow(new TimeWindow(100, 5100)));
		assertEquals(new TimeWindow(100, Long.MAX_VALUE), assigner.getCompleteWindow(new TimeWindow(100, 3100)));
		assertEquals(new TimeWindow(100, Long.MAX_VALUE), assigner.getCompleteWindow(new TimeWindow(100, 8100)));

		// test getFirstPane
		assertEquals(new TimeWindow(100, 1100), assigner.getFirstPane(new TimeWindow(100, 5100)));
		assertEquals(new TimeWindow(100, 1100), assigner.getFirstPane(new TimeWindow(100, 3100)));
		assertEquals(new TimeWindow(100, 1100), assigner.getFirstPane(new TimeWindow(100, 8100)));

		// test getLastPane
		assertEquals(new TimeWindow(4100, 5100), assigner.getLastPane(new TimeWindow(100, 5100)));
		assertEquals(new TimeWindow(2100, 3100), assigner.getLastPane(new TimeWindow(100, 3100)));
		assertEquals(new TimeWindow(7100, 8100), assigner.getLastPane(new TimeWindow(100, 8100)));
	}

	@Test
	public void testInvalidParameters() {
		thrown.expect(IllegalArgumentException.class);
		thrown.expectMessage("step > 0");
		InfiniteCumulativeWindowAssigner.of(Duration.ofSeconds(-2));
	}

	@Test
	public void testInvalidParameters3() {
		thrown.expect(IllegalArgumentException.class);
		thrown.expectMessage("size must be an integral multiple of step.");
		CumulativeWindowAssigner.of(Duration.ofSeconds(5000), Duration.ofSeconds(2000));
	}

	@Test
	public void testProperties() {
		InfiniteCumulativeWindowAssigner assigner = InfiniteCumulativeWindowAssigner.of(Duration.ofMillis(1000));

		assertTrue(assigner.isEventTime());
		assertEquals(new TimeWindow.Serializer(), assigner.getWindowSerializer(new ExecutionConfig()));

		assertTrue(assigner.withEventTime().isEventTime());
		assertFalse(assigner.withProcessingTime().isEventTime());
	}
}
