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

package org.apache.flink.runtime.executiongraph.failover;

import org.apache.flink.util.TestLogger;
import org.apache.flink.util.clock.ManualClock;

import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Unit tests for {@link FailureRateRestartBackoffTimeStrategy}. */
public class FailureRateRestartBackoffTimeStrategyTest extends TestLogger {

    private final Exception failure = new Exception();

    @Test
    public void testManyFailuresWithinRate() {
        final int numFailures = 3;
        final long intervalMS = 2L;
        final long backoffTimeMS = 0L;

        ManualClock clock = new ManualClock();

        final FailureRateRestartBackoffTimeStrategy restartStrategy =
                new FailureRateRestartBackoffTimeStrategy(clock, 3, intervalMS, backoffTimeMS);

        for (int failuresLeft = numFailures; failuresLeft > 0; failuresLeft--) {
            assertTrue(restartStrategy.notifyFailure(failure));
            // two calls to 'canRestart()' to make sure this is not used to maintain the counter
            assertTrue(restartStrategy.canRestart());
            assertTrue(restartStrategy.canRestart());
            clock.advanceTime(backoffTimeMS + 1, TimeUnit.MILLISECONDS);
        }

        assertTrue(restartStrategy.canRestart());
    }

    @Test
    public void testFailuresExceedingRate() {
        final int numFailures = 3;
        final long intervalMS = 10_000L;
        final long backoffTimeMS = 0L;
        ManualClock clock = new ManualClock();

        final FailureRateRestartBackoffTimeStrategy restartStrategy =
                new FailureRateRestartBackoffTimeStrategy(
                        clock, numFailures, intervalMS, backoffTimeMS);

        for (int failuresLeft = numFailures; failuresLeft > 0; failuresLeft--) {
            restartStrategy.notifyFailure(failure);
            assertTrue(restartStrategy.canRestart());
            clock.advanceTime(backoffTimeMS + 1, TimeUnit.MILLISECONDS);
        }

        restartStrategy.notifyFailure(failure);
        assertFalse(restartStrategy.canRestart());
    }

    @Test
    public void testBackoffTime() {
        final long backoffTimeMS = 10_000L;

        final FailureRateRestartBackoffTimeStrategy restartStrategy =
                new FailureRateRestartBackoffTimeStrategy(new ManualClock(), 1, 1, backoffTimeMS);
        restartStrategy.notifyFailure(failure);
        assertEquals(backoffTimeMS, restartStrategy.getBackoffTime());
    }

    @Test
    public void testMergeMultipleExceptionsIntoOneAttempt() {
        ManualClock clock = new ManualClock();
        final int numFailures = 3;
        final long intervalMS = 10_000L;
        final long backoffMS = 6L;
        final FailureRateRestartBackoffTimeStrategy restartStrategy =
                new FailureRateRestartBackoffTimeStrategy(
                        clock, numFailures, intervalMS, backoffMS);

        // All exceptions merged into one attempt if the time is same.
        checkMultipleExceptionsAreMerged(clock, backoffMS, restartStrategy);

        // After advance time it's a new round, so new exception will be a new attempt.
        clock.advanceTime(1, TimeUnit.MILLISECONDS);
        checkMultipleExceptionsAreMerged(clock, backoffMS, restartStrategy);

        // After advance time it's a new round, so new exception will be a new attempt.
        clock.advanceTime(1, TimeUnit.MILLISECONDS);
        checkMultipleExceptionsAreMerged(clock, backoffMS, restartStrategy);

        // After advance time it's a new round, and it reaches the maxAttempts.
        clock.advanceTime(1, TimeUnit.MILLISECONDS);
        assertThat(restartStrategy.notifyFailure(failure)).isTrue();
        assertThat(restartStrategy.canRestart()).isFalse();
    }

    private void checkMultipleExceptionsAreMerged(
            ManualClock clock,
            long expectedBackoffMS,
            FailureRateRestartBackoffTimeStrategy restartStrategy) {
        boolean expectedNewAttempt = true;
        for (int advanceMs = 0; advanceMs < expectedBackoffMS; advanceMs++) {
            for (int i = 0; i < 10; i++) {
                assertThat(restartStrategy.notifyFailure(failure)).isEqualTo(expectedNewAttempt);
                if (expectedNewAttempt) {
                    // Only the first one is new attempt, all rest of failures aren't new attempt.
                    expectedNewAttempt = false;
                }

                assertThat(restartStrategy.canRestart()).isTrue();
                assertThat(restartStrategy.getBackoffTime())
                        .isEqualTo(expectedBackoffMS - advanceMs);
            }
            clock.advanceTime(1, TimeUnit.MILLISECONDS);
        }
    }
}
