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

package org.apache.flink.connector.kafka.source.split;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * The {@link org.apache.flink.core.io.SimpleVersionedSerializer serializer} for {@link splits with
 * status}.
 */
@Internal
public class KafkaPartitionSplitWithStatusSerializer
        implements SimpleVersionedSerializer<Map<String, SplitsAssignment.SplitAssignmentStatus>> {
    private static final int CURRENT_VERSION = 0;

    @Override
    public int getVersion() {
        return CURRENT_VERSION;
    }

    @Override
    public byte[] serialize(Map<String, SplitsAssignment.SplitAssignmentStatus> splitWithStatus)
            throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(baos)) {
            out.writeInt(splitWithStatus.size());
            for (Map.Entry<String, SplitsAssignment.SplitAssignmentStatus> entry :
                    splitWithStatus.entrySet()) {
                out.writeUTF(entry.getKey());
                out.writeUTF(entry.getValue().toString());
            }
            out.flush();
            return baos.toByteArray();
        }
    }

    @Override
    public Map<String, SplitsAssignment.SplitAssignmentStatus> deserialize(
            int version, byte[] serialized) throws IOException {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
                DataInputStream in = new DataInputStream(bais)) {
            int size = in.readInt();
            Map<String, SplitsAssignment.SplitAssignmentStatus> splitWithStatus =
                    new HashMap<>(size);
            for (int i = 0; i < size; i++) {
                String splitId = in.readUTF();
                SplitsAssignment.SplitAssignmentStatus splitAssignmentStatus =
                        SplitsAssignment.SplitAssignmentStatus.valueOf(in.readUTF());
                splitWithStatus.put(splitId, splitAssignmentStatus);
            }
            return splitWithStatus;
        }
    }
}
