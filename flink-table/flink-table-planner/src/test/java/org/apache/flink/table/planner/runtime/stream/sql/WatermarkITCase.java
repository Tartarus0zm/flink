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

package org.apache.flink.table.planner.runtime.stream.sql;

import org.apache.flink.api.java.typeutils.TypeExtractor;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.scala.DataStream;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.table.planner.runtime.utils.StreamingTestBase;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.CollectionUtil;

import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** IT tests for verifying watermarks behaviour. */
class WatermarkITCase extends StreamingTestBase {

    private static final Logger LOG = LoggerFactory.getLogger(WatermarkITCase.class);

    @Test
    void testWatermarkNotMovingBack() {
        List<Row> data =
                Arrays.asList(
                        Row.of(1, LocalDateTime.parse("2024-01-01T00:00:00")),
                        Row.of(3, LocalDateTime.parse("2024-01-03T00:00:00")),
                        Row.of(2, LocalDateTime.parse("2024-01-02T00:00:00")));

        String dataId = TestValuesTableFactory.registerData(data);

        final String ddl =
                String.format(
                        "CREATE Table VirtualTable (\n"
                                + "  a INT,\n"
                                + "  c TIMESTAMP(3),\n"
                                + "  WATERMARK FOR c as c\n"
                                + ") with (\n"
                                + "  'connector' = 'values',\n"
                                + "  'bounded' = 'false',\n"
                                + "  'scan.watermark.emit.strategy' = 'on-periodic',\n"
                                + "  'enable-watermark-push-down' = 'true',\n"
                                + "  'disable-lookup' = 'true',\n"
                                + "  'data-id' = '%s'\n"
                                + ")\n",
                        dataId);

        tEnv().executeSql(ddl);
        tEnv().getConfig().set(CoreOptions.DEFAULT_PARALLELISM, 1);
        String query = "SELECT a, c, current_watermark(c) FROM VirtualTable order by c";

        final List<Row> result = CollectionUtil.iteratorToList(tEnv().executeSql(query).collect());
        final List<String> actualWatermarks =
                TestValuesTableFactory.getWatermarkOutput("VirtualTable").stream()
                        .map(
                                x ->
                                        TimestampData.fromEpochMillis(x.getTimestamp())
                                                .toLocalDateTime()
                                                .toString())
                        .collect(Collectors.toList());

        // Underneath, we use FromElementSourceFunctionWithWatermark which is a SourceFunction.
        // SourceFunction does not support watermark moving back. SourceStreamTask does not support
        // WatermarkGenerator natively. The test implementation calls
        // WatermarkGenerator#onPeriodicEmit
        // after each record, which makes the test deterministic.
        // Additionally, the GeneratedWatermarkGeneratorSupplier does not deduplicate already
        // emitted
        // watermarks. This is usually handled by the target WatermarkOutput. In this test, we do
        // not deduplicate watermarks because we use TestValuesWatermarkOutput.
        // Given the fact watermarks are generated after every record and we don't deduplicate them,
        // we have "2024-01-03T00:00" twice in the expected watermarks.
        assertThat(actualWatermarks)
                .containsExactly("2024-01-01T00:00", "2024-01-03T00:00", "2024-01-03T00:00");
        assertThat(result)
                .containsExactly(
                        Row.of(
                                1,
                                LocalDateTime.parse("2024-01-01T00:00"),
                                LocalDateTime.parse("2024-01-01T00:00")),
                        Row.of(
                                2,
                                LocalDateTime.parse("2024-01-02T00:00"),
                                LocalDateTime.parse("2024-01-03T00:00")),
                        Row.of(
                                3,
                                LocalDateTime.parse("2024-01-03T00:00"),
                                LocalDateTime.parse("2024-01-03T00:00")));
    }

    @Test
    public void testDisableWatermarkTimeout() throws Exception {
        testWatermarkTimeoutInternal(false);
    }

    @Test
    public void testEnableWatermarkTimeout() throws Exception {
        testWatermarkTimeoutInternal(true);
    }

    private void testWatermarkTimeoutInternal(boolean allowTimeoutWatermark) throws Exception {
        env().getConfig().setAutoWatermarkInterval(200L);
        env().setParallelism(1);
        TestSink.results.clear();
        TestSink2.results.clear();

        if (allowTimeoutWatermark) {
            env().getConfig().setKwaiWatermarkTimeout(3000L);
        } else {
            env().getConfig().setKwaiWatermarkTimeout(-1L);
        }

        Row row1 = Row.ofKind(RowKind.INSERT, Instant.ofEpochMilli(1000), "USD", 300);
        Row row2 = Row.ofKind(RowKind.INSERT, Instant.ofEpochMilli(4000), "CHD", 200);

        DataStream<Row> source =
                env().addSource(
                                new SourceFunction<Row>() {
                                    private boolean running = true;

                                    @Override
                                    public void run(SourceContext<Row> ctx) throws Exception {
                                        while (running) {
                                            ctx.collect(row1);
                                            ctx.collect(row2);

                                            Thread.sleep(99999);
                                        }
                                    }

                                    @Override
                                    public void cancel() {
                                        running = false;
                                    }
                                },
                                TypeExtractor.getForObject(
                                        Row.ofKind(
                                                RowKind.INSERT,
                                                Instant.ofEpochMilli(0),
                                                "USD",
                                                1)));
        Table table =
                tEnv().fromDataStream(
                                source,
                                Schema.newBuilder()
                                        .column("f0", DataTypes.TIMESTAMP_LTZ(3))
                                        .column("f1", DataTypes.STRING().notNull())
                                        .column("f2", DataTypes.INT().notNull())
                                        .watermark("f0", "f0 - INTERVAL '1' SECONDS")
                                        .primaryKey("f1")
                                        .build())
                        .as("ts", "product", "amount");

        tEnv().createTemporaryView("source", table);

        String query =
                "SELECT\n"
                        + "  CAST(window_start AS STRING) as window_start,\n"
                        + "  CAST(window_end AS STRING) as window_end,\n"
                        + "  sum(amount) as pv,\n"
                        + "  count(1) AS uv,\n"
                        + "  `product`\n"
                        + "FROM\n"
                        + "  TABLE(\n"
                        + "    CUMULATE(\n"
                        + "      TABLE source,\n"
                        + "      DESCRIPTOR(ts),\n"
                        + "      INTERVAL '1' SECONDS,\n"
                        + "      INTERVAL '60' MINUTES\n"
                        + "    )\n"
                        + "  )\n"
                        + "GROUP BY\n"
                        + "  window_start,\n"
                        + "  window_end,\n"
                        + "  product;";

        Row expectedRow1 =
                Row.ofKind(
                        RowKind.INSERT,
                        "1970-01-01 08:00:00.000",
                        "1970-01-01 08:00:02.000",
                        300,
                        1L,
                        "USD");
        Row expectedRow2 =
                Row.ofKind(
                        RowKind.INSERT,
                        "1970-01-01 08:00:00.000",
                        "1970-01-01 08:00:03.000",
                        300,
                        1L,
                        "USD");
        Row expectedRow3 =
                Row.ofKind(
                        RowKind.INSERT,
                        "1970-01-01 08:00:00.000",
                        "1970-01-01 08:00:04.000",
                        300,
                        1L,
                        "USD");
        Row expectedRow4 =
                Row.ofKind(
                        RowKind.INSERT,
                        "1970-01-01 08:00:00.000",
                        "1970-01-01 08:00:05.000",
                        200,
                        1L,
                        "CHD");

        SinkFunction sink;
        if (allowTimeoutWatermark) {
            sink = new TestSink();
        } else {
            sink = new TestSink2();
        }
        tEnv().toDataStream(tEnv().sqlQuery(query)).addSink(sink);
        StreamGraph streamGraph = env().getStreamGraph(false);
        if (allowTimeoutWatermark) {
            assertThat(streamGraph.getExecutionConfig().getKwaiWatermarkTimeout()).isEqualTo(3000L);
        } else {
            assertThat(streamGraph.getExecutionConfig().getKwaiWatermarkTimeout()).isEqualTo(-1L);
        }
        env().executeAsync();

        if (allowTimeoutWatermark) {
            waitForResults(TestSink.results, 4, 10000);
            assertThat(TestSink.results.get(0)).isEqualTo(expectedRow1);
            assertThat(TestSink.results.get(1)).isEqualTo(expectedRow2);
            assertThat(TestSink.results.get(2)).isEqualTo(expectedRow3);
            assertThat(TestSink.results.get(3)).isEqualTo(expectedRow4);
        } else {
            assertThatThrownBy(() -> waitForResults(TestSink2.results, 4, 10000))
                    .withFailMessage(() -> "Timeout waiting for results to reach expected size: 4")
                    .isInstanceOf(TimeoutException.class);
            assertThat(TestSink2.results).containsExactly(expectedRow1, expectedRow2);
        }
    }

    private void waitForResults(List<Row> results, int expectedSize, long timeoutMillis)
            throws Exception {
        long startTime = System.currentTimeMillis();
        while (System.currentTimeMillis() - startTime < timeoutMillis) {
            synchronized (results) {
                if (results.size() >= expectedSize) {
                    return;
                }
            }
            Thread.sleep(200); // 每 200 毫秒检查一次
        }
        throw new TimeoutException(
                "Timeout waiting for results to reach expected size: " + expectedSize);
    }

    public static class TestSink implements SinkFunction<Row> {

        private static final List<Row> results = new ArrayList<>();

        @Override
        public void invoke(Row value, Context context) throws Exception {
            results.add(value);
        }
    }

    public static class TestSink2 implements SinkFunction<Row> {

        private static final List<Row> results = new ArrayList<>();

        @Override
        public void invoke(Row value, Context context) throws Exception {
            results.add(value);
        }
    }
}
