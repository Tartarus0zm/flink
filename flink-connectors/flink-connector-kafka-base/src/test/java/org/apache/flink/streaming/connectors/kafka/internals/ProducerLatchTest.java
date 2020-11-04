/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.connectors.kafka.internals;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Tests for the {@link ProducerLatch}.
 */
public class ProducerLatchTest {
	private ExecutorService executors;

	@Before
	public void startExecutorService() {
		executors = Executors.newCachedThreadPool();
	}

	@After
	public void terminateExecutors() throws InterruptedException {
		while (!executors.isTerminated()) {
			executors.shutdownNow();
			executors.awaitTermination(10, TimeUnit.SECONDS);
		}
	}

	@Test
	public void waitAndThenTriggerWakeup() throws Exception {
		final ProducerLatch latchUnderTest = new ProducerLatch();
		final WaitingOnLatchCallable callable = new WaitingOnLatchCallable(latchUnderTest, false);

		latchUnderTest.block();

		executors.submit(callable);

		assertFalse(latchUnderTest.isWakeup());

		latchUnderTest.wakeup();
		assertTrue(latchUnderTest.isWakeup());
	}

	@Test
	public void waitAndThenTriggerWakeupWithException() throws Exception {
		final ProducerLatch latchUnderTest = new ProducerLatch();
		final WaitingOnLatchCallable callable = new WaitingOnLatchCallable(latchUnderTest, false);

		latchUnderTest.block();

		final Future<Boolean> resultFuture = executors.submit(callable);

		assertFalse(latchUnderTest.isWakeup());

		latchUnderTest.reportError(new Exception("test exception"));
		latchUnderTest.wakeup();
		assertTrue(latchUnderTest.isWakeup());

		try {
			resultFuture.get();
			fail("should get Exception");
		} catch (Exception e) {

		}
	}

	private static final class WaitingOnLatchCallable implements Callable<Boolean> {

		private final ProducerLatch latch;
		private final boolean isCheckpoint;

		WaitingOnLatchCallable(
			final ProducerLatch latch,
			final boolean isCheckpoint) {
			this.latch = checkNotNull(latch);
			this.isCheckpoint = isCheckpoint;
		}

		@Override
		public Boolean call() throws Exception {
			latch.waitUntilWakeup(isCheckpoint);
			return null;
		}
	}
}
