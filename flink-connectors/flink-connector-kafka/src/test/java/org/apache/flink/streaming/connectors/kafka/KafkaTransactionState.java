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

package org.apache.flink.streaming.connectors.kafka;

import java.util.Arrays;
import java.util.Map;
import java.util.stream.Collectors;

/** The state for Kafka transactions. */
public enum KafkaTransactionState {
    Empty(Byte.parseByte("0"), false),
    Ongoing(Byte.parseByte("1"), false),
    PrepareCommit(Byte.parseByte("2"), false),
    PrepareAbort(Byte.parseByte("3"), false),
    CompleteCommit(Byte.parseByte("4"), true),
    CompleteAbort(Byte.parseByte("5"), true),
    Dead(Byte.parseByte("6"), true),
    PrepareEpochFence(Byte.parseByte("7"), false);
    private static final Map<Byte, KafkaTransactionState> BYTE_TO_STATE =
            Arrays.stream(KafkaTransactionState.values())
                    .collect(Collectors.toMap(e -> e.state, e -> e));
    private final byte state;
    private final boolean terminal;

    KafkaTransactionState(byte state, boolean terminal) {
        this.state = state;
        this.terminal = terminal;
    }

    public boolean isTerminal() {
        return terminal;
    }

    static KafkaTransactionState fromByte(byte value) {
        final KafkaTransactionState state = BYTE_TO_STATE.get(value);
        if (state == null) {
            throw new IllegalArgumentException(
                    String.format("The given state %s is not supported.", value));
        }
        return state;
    }
}
