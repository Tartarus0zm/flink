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

import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.runtime.operators.window.TimeWindow;

import java.time.Duration;
import java.util.Collection;

/**
 * A special {@link CumulativeWindowAssigner} which max_size is dynamic based on idle time.
 */
public class DynamicCumulativeWindowAssigner extends CumulativeWindowAssigner {

	private static final long serialVersionUID = 1L;

	private final long idleTime;

	protected DynamicCumulativeWindowAssigner(long step, long offset, boolean isEventTime, long idleTime) {
		super(Long.MAX_VALUE, step, offset, isEventTime);
		this.idleTime = idleTime;
		if (idleTime <= step) {
			throw new IllegalArgumentException(String.format("Idle time [%s] should be bigger than step [%s]!", idleTime, step));
		}
	}

	@Override
	protected void validate(long maxSize, long step, long offset) {
		if (step <= 0) {
			throw new IllegalArgumentException(String.format("Step [%s] should be positive!", step));
		}
		if (Math.abs(offset) >= step) {
			LOGGER.warn("Offset [{}] is equals to or bigger than step [{}]!", Math.abs(offset), step);
		}
	}

	public long getIdleTime() {
		return idleTime;
	}

	@Override
	public Collection<TimeWindow> assignWindows(BaseRow element, long timestamp) {
		throw new UnsupportedOperationException("Does not support assign windows.");
	}

	@Override
	public TimeWindow getFirstNotLateAssignedWindow(long timestamp, long watermark) {
		long start = offset;
		long firstEnd = TimeWindow.getWindowStartWithOffset(timestamp, offset, step) + step;
		long firstNonLateWindowEnd = firstEnd;
		// if first window is late, then calculate the first non-late window
		if (isEventTime && firstEnd - 1 <= watermark) {
			firstNonLateWindowEnd = ((watermark + 1 - firstEnd) / step + 1) * step + firstEnd;
		}
		return new TimeWindow(start, firstNonLateWindowEnd);
	}

	@Override
	public TimeWindow getNextWindow(TimeWindow window) {
		long windowStart = window.getStart();
		long windowEnd = window.getEnd();
		return new TimeWindow(windowStart, windowEnd + step);
	}

	@Override
	public TimeWindow getLastWindow(TimeWindow pane) {
		long windowStart = offset;
		// the last window is the max size window
		return new TimeWindow(windowStart, Long.MAX_VALUE);
	}

	@Override
	public TimeWindow getCompleteWindow(TimeWindow window) {
		long windowStart = window.getStart();
		return new TimeWindow(windowStart, Long.MAX_VALUE);
	}

	// ------------------------------------------------------------------------
	//  Utilities
	// ------------------------------------------------------------------------

	/**
	 * Creates a new {@link CumulativeWindowAssigner} that assigns
	 * elements to cumulative time windows based on the element timestamp.
	 *
	 * @param step The step interval for window size to increase of the generated windows.
	 * @return The time policy.
	 */
	public static DynamicCumulativeWindowAssigner of(Duration step) {
		return new DynamicCumulativeWindowAssigner(step.toMillis(), 0, true, Long.MAX_VALUE);
	}

	/**
	 * Creates a new {@link DynamicCumulativeWindowAssigner} that assigns
	 * elements to cumulative time windows based on the element timestamp.
	 *
	 * @param idleTime The idle interval.
	 * @param step     The step interval for window size to increase of the generated windows.
	 * @return The time policy.
	 */
	public static DynamicCumulativeWindowAssigner of(Duration idleTime, Duration step) {
		return new DynamicCumulativeWindowAssigner(step.toMillis(), 0, true, idleTime.toMillis());
	}

	@Override
	public DynamicCumulativeWindowAssigner withOffset(Duration offset) {
		return new DynamicCumulativeWindowAssigner(step, offset.toMillis(), isEventTime, idleTime);
	}

	@Override
	public CumulativeWindowAssigner withEventTime() {
		return new DynamicCumulativeWindowAssigner(step, offset, true, idleTime);
	}

	@Override
	public CumulativeWindowAssigner withProcessingTime() {
		return new DynamicCumulativeWindowAssigner(step, offset, false, idleTime);
	}
}
