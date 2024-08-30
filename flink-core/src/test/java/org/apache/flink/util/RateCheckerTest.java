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

package org.apache.flink.util;

import org.apache.flink.api.common.time.Time;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link RateChecker}. * */
class RateCheckerTest {
    @Test
    void testAddAndCheck() throws Exception {
        final Time windowSize = Time.seconds(5);
        final int maxFailures = 2;
        final RateChecker checker = new RateChecker(windowSize, maxFailures);

        assertThat(checker.add()).isTrue();
        assertThat(checker.add()).isFalse();

        Thread.sleep(windowSize.toMilliseconds() * 2);

        assertThat(checker.add()).isTrue();
        assertThat(checker.add()).isFalse();
    }
}
