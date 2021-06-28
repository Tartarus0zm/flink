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

package org.apache.flink.util;

import org.apache.flink.api.common.time.Time;

import java.util.ArrayDeque;

/**
 * If it happens at least maxTimes in the interval, return false in add and check function.
 */
public class RateChecker {
	private final Time interval;
	private final int maxTimes;
	private final ArrayDeque<Long> timestampsDeque;

	public RateChecker(Time interval, int maxTimes) {
		Preconditions.checkArgument(interval.toMilliseconds() > 0, "Interval must be greater than 0.");
		Preconditions.checkArgument(maxTimes > 0, "maxTimes must be greater than 0 ms.");

		this.interval = interval;
		this.maxTimes = maxTimes;
		this.timestampsDeque = new ArrayDeque<>();
	}

	public boolean add() {
		if (isTimestampsQueueFull()) {
			timestampsDeque.remove();
		}
		timestampsDeque.add(System.currentTimeMillis());
		return check();
	}

	// If we are in the safe threshold, return true.
	// If it happens at least maxTimes in the interval, return false.
	public boolean check() {
		if (isTimestampsQueueFull()) {
			Long now = System.currentTimeMillis();
			Long earliestFailure = timestampsDeque.peek();

			// The maxTimes threshold is reached and fixed. If the maxTimestamp subtract the minTimestamp
			// is bigger than the interval threshold, it is safe and return true. Otherwise, return false.
			return (now - earliestFailure) > interval.toMilliseconds();
		} else {
			// The maxTimes threshold is not reached, it is safe and return true.
			return true;
		}
	}

	private boolean isTimestampsQueueFull() {
		return timestampsDeque.size() >= maxTimes;
	}
}
