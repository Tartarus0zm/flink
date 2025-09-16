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

package org.apache.flink.table.benchmark.batch;

import org.apache.flink.table.benchmark.Benchmark;
import org.apache.flink.table.benchmark.util.RandomBinaryRowGenerator;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.runtime.generated.GeneratedProjection;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.SmallIntType;
import org.apache.flink.table.types.logical.TinyIntType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/** Serialization benchmark. */
public class SerializationBenchmark {

    private static void addCase(
            String caseName,
            RowType type,
            int iters,
            int numRows,
            Benchmark benchmark,
            AtomicLong totalSum,
            boolean codegen) {
        LogicalType[] types = type.getChildren().toArray(new LogicalType[0]);
        RowDataSerializer serializer =
                codegen
                        ? new RowDataSerializer(types)
                        : new RowDataSerializer(types, (GeneratedProjection) null);

        // add tests
        benchmark.addCase(
                caseName,
                iters,
                new Benchmark.CaseRunnable() {

                    private List<GenericRowData> rows;

                    @Override
                    public void open() {
                        RandomBinaryRowGenerator generator = new RandomBinaryRowGenerator(type);
                        rows = new ArrayList<>(numRows);
                        for (int i = 0; i < numRows; i++) {
                            rows.add(serializer.toGenericRow(generator.generate().copy()));
                        }
                    }

                    @Override
                    public void run() {
                        long sum = 0;
                        for (int i = 0; i < numRows; i++) {
                            BinaryRowData row = serializer.toBinaryRow(rows.get(i));
                            sum += row.getLong(0);
                        }
                        totalSum.addAndGet(sum);
                    }

                    @Override
                    public void close() {
                        rows = null;
                    }
                });
    }

    @Test
    public void test() {
        int iters = 1024 * 16;
        int numRows = 1024 * 16;

        Benchmark benchmark = new Benchmark("SerBenchmark", numRows).useNs();
        AtomicLong totalSum = new AtomicLong();

        RowType type1 =
                RowType.of(
                        new BigIntType(),
                        new BooleanType(),
                        new TinyIntType(),
                        new SmallIntType(),
                        new IntType(),
                        new FloatType(),
                        new DoubleType());
        addCase("codegen_var_types", type1, iters, numRows, benchmark, totalSum, true);
        addCase("handWritten_var_types", type1, iters, numRows, benchmark, totalSum, false);

        RowType type2 =
                RowType.of(
                        new VarCharType(),
                        new BooleanType(),
                        new VarCharType(),
                        new VarCharType(),
                        new VarCharType(),
                        new FloatType(),
                        new VarCharType());
        addCase("codegen_string", type2, iters, numRows, benchmark, totalSum, true);
        addCase("handWritten_string", type2, iters, numRows, benchmark, totalSum, false);

        /*
        Java HotSpot(TM) 64-Bit Server VM 1.8.0_441-b07 on Mac OS X 15.6.1
        Apple M2 Pro
        SerBenchmark:                                                        Best/Avg Time(ns)    Row Rate(M/s)      Per Row(ns)   Relative
        --------------------------------------------------------------------------------------------------------------------------------------------------------------------
        OPERATORTEST_SerBenchmark_codegen_var_types                          176125 / 196095             93.0             10.7       1.0X
        OPERATORTEST_SerBenchmark_handWritten_var_types                      1272500 / 1850774             12.9             77.7       0.1X
        OPERATORTEST_SerBenchmark_codegen_string                             863083 / 1012652             19.0             52.7       0.2X
        OPERATORTEST_SerBenchmark_handWritten_string                         1543459 / 1686102             10.6             94.2       0.1X
        */
        benchmark.run();
        System.out.println("SerializationBenchmark totalSum: " + totalSum);
    }
}
