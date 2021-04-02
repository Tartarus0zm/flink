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

package org.apache.flink.table.planner.runtime.stream.sql

import java.math.BigDecimal
import java.util.concurrent.TimeUnit

import org.apache.flink.api.common.time.Time
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.scala._
import org.apache.flink.table.api.config.ExecutionConfigOptions.{TABLE_EXEC_WINDOW_AGG_ALLOW_LATENESS, TABLE_EXEC_WINDOW_AGG_ALLOW_LATENESS_DEPENDS_ON_TLL_ENABLED, TABLE_EXEC_WINDOW_AGG_RETRACT_INPUT_STREAM_ENABLED}
import org.apache.flink.table.api.config.OptimizerConfigOptions
import org.apache.flink.table.api.scala._
import org.apache.flink.table.api.{TableConfig, Types}
import org.apache.flink.table.planner.plan.utils.JavaUserDefinedAggFunctions.WeightedAvg
import org.apache.flink.table.planner.plan.utils.WindowEmitStrategy._
import org.apache.flink.table.planner.runtime.utils.StreamingWithStateTestBase.StateBackendMode
import org.apache.flink.table.planner.runtime.utils.TimeTestUtil.TimestampAndWatermarkWithOffset
import org.apache.flink.table.planner.runtime.utils._
import org.apache.flink.table.planner.utils.TableConfigUtils.getMillisecondFromConfigDuration
import org.apache.flink.types.Row
import org.junit.Assert.assertEquals
import org.junit.{Before, Test}
import org.junit.runner.RunWith
import org.junit.runners.Parameterized

import scala.collection.Seq

@RunWith(classOf[Parameterized])
class SplitWindowAggregateITCase(mode: StateBackendMode)
  extends StreamingWithStateTestBase(mode) {

  // -------------------------------------------------------------------------------
  // Expected output data for TUMBLE WINDOW tests
  // Result of CUBE(`int`), ROLLUP(`int`), GROUPING SETS((`int`),()) should be same
  // -------------------------------------------------------------------------------
  val TumbleWindowGroupSetExpectedData = Seq(
    "0,0,0,1970-01-01T00:00:00.003,1,1",
    "0,0,0,1970-01-01T00:00:00.003,2,1",
    "0,1,1,1970-01-01T00:00:00.003,null,2",
    "0,0,0,1970-01-01T00:00:00.006,2,1",
    "0,0,0,1970-01-01T00:00:00.006,5,1",
    "0,1,1,1970-01-01T00:00:00.006,null,2",
    "0,0,0,1970-01-01T00:00:00.009,3,2",
    "0,0,0,1970-01-01T00:00:00.009,5,1",
    "0,1,1,1970-01-01T00:00:00.009,null,3",
    "0,0,0,1970-01-01T00:00:00.018,4,1",
    "0,1,1,1970-01-01T00:00:00.018,null,1",
    "0,0,0,1970-01-01T00:00:00.033,4,0",
    "0,1,1,1970-01-01T00:00:00.033,null,0")

  val TumbleWindowCubeExpectedData = TumbleWindowGroupSetExpectedData

  val TumbleWindowRollupExpectedData = TumbleWindowGroupSetExpectedData

  val data = List(
    (1L, 1, 1d, 1f, new BigDecimal("1"), "Hi", "a"),
    (2L, 2, 2d, 2f, new BigDecimal("2"), "Hallo", "a"),
    (3L, 2, 2d, 2f, new BigDecimal("2"), "Hello", "a"),
    (4L, 5, 5d, 5f, new BigDecimal("5"), "Hello", "a"),
    (7L, 3, 3d, 3f, new BigDecimal("3"), "Hello", "b"),
    (6L, 5, 5d, 5f, new BigDecimal("5"), "Hello", "a"),
    (8L, 3, 3d, 3f, new BigDecimal("3"), "Hello world", "a"),
    (16L, 4, 4d, 4f, new BigDecimal("4"), "Hello world", "b"),
    (32L, 4, 4d, 4f, new BigDecimal("4"), null.asInstanceOf[String], null.asInstanceOf[String]))

  @Before
  override def before(): Unit = {
    super.before()
    tEnv.getConfig.getConfiguration.setBoolean(
      OptimizerConfigOptions.TABLE_OPTIMIZER_WINDOW_PARTIAL_FINAL_ENABLED, true)
    tEnv.getConfig.getConfiguration.setBoolean(
      OptimizerConfigOptions.TABLE_OPTIMIZER_DISTINCT_AGG_SPLIT_ENABLED, true)
    tEnv.getConfig.getConfiguration.setBoolean(
      OptimizerConfigOptions.TABLE_OPTIMIZER_MAX_AGG_SPLIT_ENABLED, true)
    tEnv.getConfig.getConfiguration.setBoolean(
      OptimizerConfigOptions.TABLE_OPTIMIZER_MIN_AGG_SPLIT_ENABLED, true)
    tEnv.getConfig.getConfiguration.setBoolean(
      OptimizerConfigOptions.TABLE_OPTIMIZER_FIRST_VALUE_AGG_SPLIT_ENABLED, true)
    tEnv.getConfig.getConfiguration.setBoolean(
      OptimizerConfigOptions.TABLE_OPTIMIZER_LAST_VALUE_AGG_SPLIT_ENABLED, true)
  }

  @Test
  def testWindowAggWithDeduplicateAsInput(): Unit = {
    val data = List(
      (3L, 2, 2d, 2f, new BigDecimal("2"), "Hello", "a"),
      (4L, 5, 5d, 5f, new BigDecimal("5"), "Hello", "a"),
      (6L, 5, 5d, 5f, new BigDecimal("5"), "Hello", "a"),
      (7L, 3, 3d, 3f, new BigDecimal("3"), "Hello", "b")
    )
    tEnv.getConfig.getConfiguration.setBoolean(
      TABLE_EXEC_WINDOW_AGG_RETRACT_INPUT_STREAM_ENABLED, true)
    tEnv.getConfig.getConfiguration.setBoolean(
      TABLE_EXEC_WINDOW_AGG_ALLOW_LATENESS_DEPENDS_ON_TLL_ENABLED, false)
    tEnv.getConfig.getConfiguration.setString(
      TABLE_EXEC_WINDOW_AGG_ALLOW_LATENESS, "5 ms")
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(new TimestampAndWatermarkWithOffset
        [(Long, Int, Double, Float, BigDecimal, String, String)](0L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'bigdec, 'string, 'name)
    tEnv.registerTable("T1", table)
    val sql =
      """
        |SELECT
        |`string`,
        |TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |TUMBLE_END(rowtime, INTERVAL '0.005' SECOND) as w_end,
        |COUNT(distinct `name`) AS cnt
        |FROM
        | (
        | SELECT `string`, name, rowtime
        | FROM (
        |  SELECT *,
        |  ROW_NUMBER() OVER (PARTITION BY `string` ORDER BY rowtime DESC) as rowNum
        |   FROM T1
        | )
        | WHERE rowNum = 1
        |)
        |GROUP BY `string`, TUMBLE(rowtime, INTERVAL '0.005' SECOND)
        |""".stripMargin
    val sink = new TestingRetractSink
    tEnv.sqlQuery(sql).toRetractStream[Row].addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "(true,Hello,1970-01-01T00:00,1970-01-01T00:00:00.005,1)",
      "(false,Hello,1970-01-01T00:00,1970-01-01T00:00:00.005,1)",
      "(true,Hello,1970-01-01T00:00,1970-01-01T00:00:00.005,0)",
      "(true,Hello,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1)"
    )
    assertEquals(expected, sink.getRawResults)
  }

  @Test
  def testWindowAggWithEarlyFireWindowAggAsInput(): Unit = {
    tEnv.getConfig.getConfiguration.setBoolean(TABLE_EXEC_EMIT_EARLY_FIRE_ENABLED, true)
    tEnv.getConfig.getConfiguration.setString(TABLE_EXEC_EMIT_EARLY_FIRE_DELAY, "1 ms")
    tEnv.getConfig.getConfiguration.setBoolean(
      TABLE_EXEC_WINDOW_AGG_RETRACT_INPUT_STREAM_ENABLED, true)
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(new TimestampAndWatermarkWithOffset
        [(Long, Int, Double, Float, BigDecimal, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'bigdec, 'string, 'name)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT SUM(cnt)
        |FROM (
        |  SELECT COUNT(distinct `name`) AS cnt, TUMBLE_ROWTIME(rowtime, INTERVAL '10' SECOND) AS ts
        |  FROM T1
        |  GROUP BY `int`, `string`, TUMBLE(rowtime, INTERVAL '10' SECOND)
        |)
        |GROUP BY TUMBLE(ts, INTERVAL '10' SECOND)
        |""".stripMargin

    val sink = new TestingRetractSink
    tEnv.sqlQuery(sql).toRetractStream[Row].addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq("7")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testCascadingTumbleWindow(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, BigDecimal, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'bigdec, 'string, 'name)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT SUM(cnt)
        |FROM (
        |  SELECT COUNT(distinct `name`) AS cnt, TUMBLE_ROWTIME(rowtime, INTERVAL '10' SECOND) AS ts
        |  FROM T1
        |  GROUP BY `int`, `string`, TUMBLE(rowtime, INTERVAL '10' SECOND)
        |)
        |GROUP BY TUMBLE(ts, INTERVAL '10' SECOND)
        |""".stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq("7")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testEventTimeTumblingWindowWithAllowLateness(): Unit = {
    // wait 10 millisecond for late elements
    tEnv.getConfig.setIdleStateRetentionTime(
      Time.milliseconds(10), Time.minutes(6))
    // emit result without delay after watermark
    withLateFireDelay(tEnv.getConfig, Time.of(0, TimeUnit.NANOSECONDS))
    val data = List(
      (1L, 1, "Hi"),
      (2L, 2, "Hello"),
      (4L, 2, "Hello"),
      (8L, 3, "Hello world"),
      (4L, 3, "Hello"),         // out of order
      (16L, 3, "Hello world"),
      (9L, 4, "Hello world"),   // out of order
      (3L, 1, "Hi"))           // too late, drop

    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(new TimestampAndWatermarkWithOffset[(Long, Int, String)](0L))
    val table = stream.toTable(tEnv, 'long, 'int, 'string, 'rowtime.rowtime)
    tEnv.registerTable("T1", table)
    tEnv.registerFunction("weightAvgFun", new WeightedAvg)

    val sql =
      """
        |SELECT
        |  `string`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `long`),
        |  COUNT(`int`),
        |  CAST(AVG(`int`) AS INT),
        |  weightAvgFun(`long`, `int`),
        |  MIN(`int`),
        |  MAX(`int`),
        |  SUM(`int`)
        |FROM T1
        |GROUP BY `string`, TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val result = tEnv.sqlQuery(sql)

    val fieldTypes: Array[TypeInformation[_]] = Array(
      Types.STRING,
      Types.LOCAL_DATE_TIME,
      Types.LOCAL_DATE_TIME,
      Types.LONG,
      Types.LONG,
      Types.INT,
      Types.LONG,
      Types.INT,
      Types.INT,
      Types.INT)
    val fieldNames = fieldTypes.indices.map("f" + _).toArray

    val sink = new TestingUpsertTableSink(Array(0, 1)).configure(fieldNames, fieldTypes)
    tEnv.registerTableSink("MySink", sink)
    tEnv.insertInto("MySink", result)
    tEnv.execute("test")

    val expected = Seq(
      "Hi,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,1,1,1,1,1",
      "Hello,1970-01-01T00:00,1970-01-01T00:00:00.005,2,3,2,3,2,3,7",
      "Hello world,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,3,16,3,3,3",
      "Hello world,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2,2,3,8,3,4,7")
    assertEquals(expected.sorted.mkString("\n"), sink.getUpsertResults.sorted.mkString("\n"))
  }

  private def withLateFireDelay(tableConfig: TableConfig, interval: Time): Unit = {
    val intervalInMillis = interval.toMilliseconds
    val preLateFireInterval = getMillisecondFromConfigDuration(tableConfig,
      TABLE_EXEC_EMIT_LATE_FIRE_DELAY)
    if (preLateFireInterval != null && (preLateFireInterval != intervalInMillis)) {
      // lateFireInterval of the two query config is not equal and not the default
      throw new RuntimeException(
        "Currently not support different lateFireInterval configs in one job")
    }
    tableConfig.getConfiguration.setBoolean(TABLE_EXEC_EMIT_LATE_FIRE_ENABLED, true)
    tableConfig.getConfiguration.setString(
      TABLE_EXEC_EMIT_LATE_FIRE_DELAY, intervalInMillis + " ms")
  }

  @Test(expected = classOf[RuntimeException])
  def testTumblingWindowWithSameWindowSizeAndDelayError(): Unit = {
    val stream = env.fromCollection(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset[(
          Long, Int, Double, Float, BigDecimal, String, String)](0L))
    val table =
      stream.toTable(tEnv, 'rowtime.rowtime, 'int, 'double, 'float, 'bigdec, 'string, 'name)
    tEnv.registerTable("T1", table)
    tEnv.getConfig.getConfiguration.setBoolean("table.exec.emit.early-fire.enabled", true)
    tEnv.getConfig.getConfiguration.setString("table.exec.emit.early-fire.delay", "10 ms")

    val sql =
      """
        | SELECT
        | `string`,
        | name,
        | count(distinct `int`),
        | TUMBLE_START(rowtime, INTERVAL '0.01' SECOND),
        | TUMBLE_END(rowtime, INTERVAL '0.01' SECOND)
        | FROM T1
        | GROUP BY `string`, name, TUMBLE(rowtime, INTERVAL '0.01' SECOND)
      """.stripMargin
    val sink = new TestingRetractSink
    tEnv.sqlQuery(sql).toRetractStream[Row].addSink(sink)
    env.execute()
  }

  @Test
  def testAutoOptimizeTumblingWindowWithSameWindowSizeAndDelay(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset[(
          Long, Int, Double, Float, BigDecimal, String, String)](0L))
    val table =
      stream.toTable(tEnv, 'rowtime.rowtime, 'int, 'double, 'float, 'bigdec, 'string, 'name)
    tEnv.registerTable("T1", table)
    tEnv.getConfig.getConfiguration.setBoolean("table.exec.emit.early-fire.enabled", true)
    tEnv.getConfig.getConfiguration
      .setBoolean("kwai.table.conf.table.exec.auto.optimize.emit.early-fire.enabled", true)
    tEnv.getConfig.getConfiguration.setString("table.exec.emit.early-fire.delay", "10 ms")

    val sql =
      """
        | SELECT
        | `string`,
        | name,
        | count(distinct `int`),
        | TUMBLE_START(rowtime, INTERVAL '0.01' SECOND),
        | TUMBLE_END(rowtime, INTERVAL '0.01' SECOND)
        | FROM T1
        | GROUP BY `string`, name, TUMBLE(rowtime, INTERVAL '0.01' SECOND)
      """.stripMargin
    val sink = new TestingRetractSink
    tEnv.sqlQuery(sql).toRetractStream[Row].addSink(sink)
    env.execute()
    val expected = Seq(
      "(true,Hallo,a,1,1970-01-01T00:00,1970-01-01T00:00:00.010)",
      "(true,Hello world,a,1,1970-01-01T00:00,1970-01-01T00:00:00.010)",
      "(true,Hello world,b,1,1970-01-01T00:00:00.010,1970-01-01T00:00:00.020)",
      "(true,Hello,a,2,1970-01-01T00:00,1970-01-01T00:00:00.010)",
      "(true,Hello,b,1,1970-01-01T00:00,1970-01-01T00:00:00.010)",
      "(true,Hi,a,1,1970-01-01T00:00,1970-01-01T00:00:00.010)",
      "(true,null,null,1,1970-01-01T00:00:00.030,1970-01-01T00:00:00.040)")
    assertEquals(expected.sorted, sink.getRawResults.sorted)
  }

  @Test
  def testEventTimeSplitTumblingWindowWithCountAndAvg(): Unit = {
    val data = List(
      (1L, 1, "Hi"),
      (2L, 2, "Hello"),
      (4L, 2, "Hello"),
      (8L, 3, "Hello world"),
      (16L, 3, "Hello world"))

    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(new TimestampAndWatermarkWithOffset[(Long, Int, String)](0L))
    val table = stream.toTable(tEnv, 'long, 'int, 'string, 'rowtime.rowtime)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `long`),
        |  COUNT(`int`),
        |  CAST(AVG(`int`) AS INT),
        |  MIN(`int`),
        |  MAX(`int`),
        |  SUM(`int`)
        |FROM T1
        |GROUP BY `string`, TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val result = tEnv.sqlQuery(sql)

    val fieldTypes: Array[TypeInformation[_]] = Array(
      Types.STRING,
      Types.LOCAL_DATE_TIME,
      Types.LOCAL_DATE_TIME,
      Types.LONG,
      Types.LONG,
      Types.INT,
      Types.INT,
      Types.INT,
      Types.INT)
    val fieldNames = fieldTypes.indices.map("f" + _).toArray

    val sink = new TestingUpsertTableSink(Array(0, 1)).configure(fieldNames, fieldTypes)
    tEnv.registerTableSink("MySink", sink)
    tEnv.insertInto("MySink", result)
    tEnv.execute("test")

    val expected = Seq(
      "Hi,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,1,1,1,1",
      "Hello,1970-01-01T00:00,1970-01-01T00:00:00.005,2,2,2,2,2,4",
      "Hello world,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,3,3,3,3",
      "Hello world,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,3,3,3,3")
    assertEquals(expected.sorted.mkString("\n"), sink.getUpsertResults.sorted.mkString("\n"))
  }

  @Test
  def testEventTimeSplitTumblingWindow(): Unit = {
    val data = List(
      (1L, 1, "Hi"),
      (2L, 2, "Hello"),
      (4L, 2, "Hello"),
      (8L, 3, "Hello world"),
      (16L, 3, "Hello world"))

    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(new TimestampAndWatermarkWithOffset[(Long, Int, String)](0L))
    val table = stream.toTable(tEnv, 'long, 'int, 'string, 'rowtime.rowtime)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  TUMBLE_ROWTIME(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `string`),
        |  COUNT(`int`)
        |FROM T1
        |GROUP BY TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val result = tEnv.sqlQuery(sql)

    val fieldTypes: Array[TypeInformation[_]] = Array(
      Types.LOCAL_DATE_TIME,
      Types.LOCAL_DATE_TIME,
      Types.LOCAL_DATE_TIME,
      Types.LONG,
      Types.LONG)
    val fieldNames = fieldTypes.indices.map("f" + _).toArray

    val sink = new TestingUpsertTableSink(Array(0, 1)).configure(fieldNames, fieldTypes)
    tEnv.registerTableSink("MySink", sink)
    tEnv.insertInto("MySink", result)
    tEnv.execute("test")

    val expected = Seq(
      "1970-01-01T00:00,1970-01-01T00:00:00.005,1970-01-01T00:00:00.004,2,3",
      "1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1970-01-01T00:00:00.009,1,1",
      "1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1970-01-01T00:00:00.019,1,1")
    assertEquals(expected.sorted.mkString("\n"), sink.getUpsertResults.sorted.mkString("\n"))
  }

  @Test
  def testEventTimeSplitTumblingWindowMultipleDistinctAggOnSameColumn(): Unit = {
    val data = List(
      (1L, 1, "Hi"),
      (2L, 2, "Hello"),
      (4L, 2, "Hello"),
      (8L, 3, "Hello world"),
      (16L, 3, "Hello world"))

    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(new TimestampAndWatermarkWithOffset[(Long, Int, String)](0L))
    val table = stream.toTable(tEnv, 'long, 'int, 'string, 'rowtime.rowtime)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  TUMBLE_ROWTIME(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `string`),
        |  COUNT(DISTINCT `string`) FILTER (WHERE `int` <> 1),
        |  COUNT(`int`)
        |FROM T1
        |GROUP BY TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val result = tEnv.sqlQuery(sql)

    val fieldTypes: Array[TypeInformation[_]] = Array(
      Types.LOCAL_DATE_TIME,
      Types.LOCAL_DATE_TIME,
      Types.LOCAL_DATE_TIME,
      Types.LONG,
      Types.LONG,
      Types.LONG)
    val fieldNames = fieldTypes.indices.map("f" + _).toArray

    val sink = new TestingUpsertTableSink(Array(0, 1)).configure(fieldNames, fieldTypes)
    tEnv.registerTableSink("MySink", sink)
    tEnv.insertInto("MySink", result)
    tEnv.execute("test")

    val expected = Seq(
      "1970-01-01T00:00,1970-01-01T00:00:00.005,1970-01-01T00:00:00.004,2,1,3",
      "1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1970-01-01T00:00:00.009,1,1,1",
      "1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1970-01-01T00:00:00.019,1,1,1")
    assertEquals(expected.sorted.mkString("\n"), sink.getUpsertResults.sorted.mkString("\n"))
  }

  @Test
  def testEventTimeSplitTumblingWindowMultipleDistinctAggOnDifferentColumn(): Unit = {
    val data = List(
      (1L, 1, "Hi"),
      (2L, 2, "Hello"),
      (3L, 3, "Hello"),
      (4L, 2, "Hello"),
      (8L, 3, "Hello world"),
      (16L, 3, "Hello world"))

    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(new TimestampAndWatermarkWithOffset[(Long, Int, String)](0L))
    val table = stream.toTable(tEnv, 'long, 'int, 'string, 'rowtime.rowtime)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  TUMBLE_ROWTIME(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `string`),
        |  COUNT(DISTINCT `int`),
        |  COUNT(`int`)
        |FROM T1
        |GROUP BY TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val result = tEnv.sqlQuery(sql)

    val fieldTypes: Array[TypeInformation[_]] = Array(
      Types.LOCAL_DATE_TIME,
      Types.LOCAL_DATE_TIME,
      Types.LOCAL_DATE_TIME,
      Types.LONG,
      Types.LONG,
      Types.LONG)
    val fieldNames = fieldTypes.indices.map("f" + _).toArray

    val sink = new TestingUpsertTableSink(Array(0, 1)).configure(fieldNames, fieldTypes)
    tEnv.registerTableSink("MySink", sink)
    tEnv.insertInto("MySink", result)
    tEnv.execute("test")

    val expected = Seq(
      "1970-01-01T00:00,1970-01-01T00:00:00.005,1970-01-01T00:00:00.004,2,3,4",
      "1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1970-01-01T00:00:00.009,1,1,1",
      "1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1970-01-01T00:00:00.019,1,1,1")
    assertEquals(expected.sorted.mkString("\n"), sink.getUpsertResults.sorted.mkString("\n"))
  }
}
