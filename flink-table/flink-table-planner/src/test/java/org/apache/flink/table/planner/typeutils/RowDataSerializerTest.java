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

package org.apache.flink.table.planner.typeutils;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.types.RowKind;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Test for {@link RowDataSerializer}. */
public class RowDataSerializerTest {

    private final RowDataSerializer serializer = new RowDataSerializer(new IntType());

    @Test
    public void testCodegen() {
        BinaryRowData row = serializer.toBinaryRow(GenericRowData.of(3));
        assertTrue(serializer.projection().getClass().getName().startsWith("ToBinary"));
        assertEquals(3, row.getInt(0));
    }

    @Test
    public void testHeader() {
        GenericRowData input = GenericRowData.of(3);
        input.setRowKind(RowKind.DELETE);
        BinaryRowData row = serializer.toBinaryRow(input);
        assertEquals(3, row.getInt(0));
        assertEquals(RowKind.DELETE, row.getRowKind());
    }

    @Test
    public void testReuseBinary() {
        BinaryRowData input = serializer.toBinaryRow(GenericRowData.of(3));
        BinaryRowData row = serializer.toBinaryRow(input);
        assertSame(input, row);
    }
}
