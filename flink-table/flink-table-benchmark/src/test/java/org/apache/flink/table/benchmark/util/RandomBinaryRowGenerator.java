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

package org.apache.flink.table.benchmark.util;

import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import java.util.Random;

/** BinaryRow random generator. */
public class RandomBinaryRowGenerator {

    private final RowType rowType;
    private final BinaryRowData row;
    private final BinaryRowWriter writer;
    private final Random rnd;

    public RandomBinaryRowGenerator(RowType rowType) {
        this.rowType = rowType;
        this.row = new BinaryRowData(rowType.getFieldCount());
        this.writer = new BinaryRowWriter(row);
        this.rnd = new Random();
    }

    public BinaryRowData generate() {
        writer.reset();
        for (int i = 0; i < rowType.getFieldCount(); i++) {
            LogicalTypeRoot r = rowType.getTypeAt(i).getTypeRoot();
            if (r == LogicalTypeRoot.BOOLEAN) {
                writer.writeBoolean(i, rnd.nextBoolean());
            } else if (r == LogicalTypeRoot.TINYINT) {
                writer.writeByte(i, (byte) rnd.nextInt());
            } else if (r == LogicalTypeRoot.SMALLINT) {
                writer.writeShort(i, (short) rnd.nextInt());
            } else if (r == LogicalTypeRoot.INTEGER) {
                writer.writeInt(i, rnd.nextInt());
            } else if (r == LogicalTypeRoot.BIGINT) {
                writer.writeLong(i, rnd.nextLong());
            } else if (r == LogicalTypeRoot.FLOAT) {
                writer.writeFloat(i, rnd.nextFloat() * rnd.nextLong());
            } else if (r == LogicalTypeRoot.DOUBLE) {
                writer.writeDouble(i, rnd.nextDouble() * rnd.nextLong());
            } else if (r == LogicalTypeRoot.VARCHAR || r == LogicalTypeRoot.CHAR) {
                byte[] bytes = new byte[20];
                rnd.nextBytes(bytes);
                writer.writeString(i, StringData.fromBytes(bytes));
            } else {
                throw new RuntimeException("Not support type root: " + r);
            }
        }
        writer.complete();
        return row;
    }
}
