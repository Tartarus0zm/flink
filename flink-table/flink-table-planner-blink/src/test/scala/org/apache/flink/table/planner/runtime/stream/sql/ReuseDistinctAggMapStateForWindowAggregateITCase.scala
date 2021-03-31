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

import org.apache.flink.api.scala._
import org.apache.flink.table.api.scala._
import org.apache.flink.table.planner.runtime.stream.sql.ReuseDistinctAggMapStateITCase.{DistinctMapStateMode, PartialAggOff, ReuseDistinctMapStateOff, ReuseDistinctMapStateOn}
import org.apache.flink.table.planner.runtime.utils.StreamingWithStateTestBase.{HEAP_BACKEND, ROCKSDB_BACKEND, StateBackendMode}
import org.apache.flink.table.planner.runtime.utils.TimeTestUtil.TimestampAndWatermarkWithOffset
import org.apache.flink.table.planner.runtime.utils.TestingAppendSink
import org.apache.flink.types.Row

import java.util

import scala.collection.Seq
import scala.collection.JavaConversions._

import org.junit.Assert.assertEquals
import org.junit.runner.RunWith
import org.junit.runners.Parameterized
import org.junit.Test

@RunWith(classOf[Parameterized])
class ReuseDistinctAggMapStateForWindowAggregateITCase(
    reuseMapStateMode: DistinctMapStateMode,
    backend: StateBackendMode)
  extends ReuseDistinctAggMapStateITCase(
    PartialAggOff, reuseMapStateMode, backend) {

  val data = List(
    (1L, 1, 1d, 1f, "Hi", "a"),
    (2L, 2, 2d, 2f, "Hallo", "a"),
    (3L, 2, 2d, 2f, "Hello", "a"),
    (4L, 5, 5d, 5f, "Hello", "a"),
    (7L, 3, 3d, 3f, "Hello", "b"),
    (6L, 5, 5d, 5f, "Hello", "a"),
    (8L, 3, 3d, 3f, "Hello world", "a"),
    (16L, 4, 4d, 4f, "Hello world", "b"),
    (32L, 4, 4d, 4f, null.asInstanceOf[String], null.asInstanceOf[String]))

  @Test
  def testSimple(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND),
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') OR
        |  `string` IS NULL
        |GROUP BY `string`,
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink()
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "Hello,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hello,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hello world,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hallo,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "null,1970-01-01T00:00:00.030,1970-01-01T00:00:00.035,1",
      "Hi,1970-01-01T00:00,1970-01-01T00:00:00.005,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testMultipleDistinctAggCall(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`),
        |  COUNT(DISTINCT `int`),
        |  CAST(AVG(`int`) AS INT)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY `string`,
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink()
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "Hello,1970-01-01T00:00,1970-01-01T00:00:00.005,2,2,3",
      "Hello,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2,2,4",
      "Hello world,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,3",
      "Hello world,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,4",
      "Hallo,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,2",
      "Hi,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testMultipleGroupKey(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') AND
        |  `name` IN ('a', 'b', 'c')
        |GROUP BY `string`, `name`,
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink()
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "Hello,a,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hallo,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testAggWithFilter(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY `string`, TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink()
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "Hello,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello world,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello world,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hallo,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hi,1970-01-01T00:00,1970-01-01T00:00:00.005,0")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testGroupingSet(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,a,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "null,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "null,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testGroupingSetWithMultipleDistinctAggCall(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`),
        |  COUNT(DISTINCT `int`),
        |  CAST(AVG(`int`) AS INT)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`),(`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,a,1970-01-01T00:00,1970-01-01T00:00:00.005,3,3,2",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,2,2,3",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2,2,4",
      "null,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2,2,4",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,2",
      "null,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,3",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,3",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,4",
      "null,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,4",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testGroupingSetWithAggCallWithFilterClause(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "null,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "null,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,0")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testGroupingSetWithMultipleGroupKey(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') AND
        |  `name` IN ('a', 'b', 'c')
        |GROUP BY GROUPING SETS ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,a,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "null,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "null,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testGroupingSetWithGroupId(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  GROUP_ID() AS g,
        |  GROUPING(`string`) AS gb,
        |  GROUPING(`name`) AS gc,
        |  GROUPING_ID(`string`) AS gib,
        |  GROUPING_ID(`name`) AS gic,
        |  GROUPING_ID(`string`, `name`) AS gid,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,a,0,1,0,1,0,2,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "Hello,null,0,0,1,0,1,1,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hello,null,0,0,1,0,1,1,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "null,a,0,1,0,1,0,2,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hallo,null,0,0,1,0,1,1,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "null,b,0,1,0,1,0,2,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,0,0,1,0,1,1,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,0,0,1,0,1,1,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,b,0,1,0,1,0,2,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,null,0,0,1,0,1,1,1970-01-01T00:00,1970-01-01T00:00:00.005,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testCube(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,null,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "null,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "null,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,a,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "null,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hello world,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello,a,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hallo,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "null,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "null,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testCubeWithMultipleDistinctAggCall(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`),
        |  COUNT(DISTINCT `int`),
        |  CAST(AVG(`int`) AS INT)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`),(`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,null,1970-01-01T00:00,1970-01-01T00:00:00.005,3,3,2",
      "null,a,1970-01-01T00:00,1970-01-01T00:00:00.005,3,3,2",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,2,2,3",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2,2,4",
      "null,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2,2,3",
      "null,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2,2,4",
      "Hello world,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,4",
      "null,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,4",
      "Hello,a,1970-01-01T00:00,1970-01-01T00:00:00.005,2,2,3",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,2",
      "Hallo,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,2",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,3",
      "null,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,3",
      "Hello,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,5",
      "Hello world,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,3",
      "null,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,4",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,4",
      "Hi,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,1",
      "Hello,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,3",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testCubeWithAggCallWithFilterClause(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "null,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "null,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "null,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello world,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hallo,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "null,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello world,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "null,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,a,1970-01-01T00:00,1970-01-01T00:00:00.005,0",
      "Hello,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,0")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testCubeWithMultipleGroupKey(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') AND
        |  `name` IN ('a', 'b', 'c')
        |GROUP BY CUBE ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,null,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "null,a,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "null,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "null,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hello world,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello,a,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hallo,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "null,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "null,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testCubeWithGroupId(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  GROUP_ID() AS g,
        |  GROUPING(`string`) AS gb,
        |  GROUPING(`name`) AS gc,
        |  GROUPING_ID(`string`) AS gib,
        |  GROUPING_ID(`name`) AS gic,
        |  GROUPING_ID(`string`, `name`) AS gid,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,null,0,1,1,1,1,3,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "null,a,0,1,0,1,0,2,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "Hello,null,0,0,1,0,1,1,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hello,null,0,0,1,0,1,1,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "null,null,0,1,1,1,1,3,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "null,a,0,1,0,1,0,2,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hello world,b,0,0,0,0,0,0,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,null,0,1,1,1,1,3,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello,a,0,0,0,0,0,0,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hallo,null,0,0,1,0,1,1,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hallo,a,0,0,0,0,0,0,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello world,null,0,0,1,0,1,1,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "null,b,0,1,0,1,0,2,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello,a,0,0,0,0,0,0,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,a,0,0,0,0,0,0,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "null,b,0,1,0,1,0,2,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello world,null,0,0,1,0,1,1,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,a,0,0,0,0,0,0,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,b,0,0,0,0,0,0,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hi,null,0,0,1,0,1,1,1970-01-01T00:00,1970-01-01T00:00:00.005,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testRollup(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,null,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "null,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hello world,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello,a,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hallo,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello world,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testRollupWithMultipleDistinctAggCall(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`),
        |  COUNT(DISTINCT `int`),
        |  CAST(AVG(`int`) AS INT)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`),(`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,null,1970-01-01T00:00,1970-01-01T00:00:00.005,3,3,2",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,2,2,3",
      "null,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2,2,3",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2,2,4",
      "Hello world,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,4",
      "null,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,4",
      "Hello,a,1970-01-01T00:00,1970-01-01T00:00:00.005,2,2,3",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,2",
      "Hallo,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,2",
      "Hello world,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,3",
      "Hello,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,5",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,3",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1,1,4",
      "Hi,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,1",
      "Hello,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1,1,3",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1,1,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testRollupWithAggCallWithFilterClause(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "null,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello world,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hallo,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello world,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,a,1970-01-01T00:00,1970-01-01T00:00:00.005,0",
      "Hello,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,0",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,0")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testRollupWithMultipleGroupKey(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') AND
        |  `name` IN ('a', 'b', 'c')
        |GROUP BY ROLLUP ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,null,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "Hello,null,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "null,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hello,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hello world,b,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello,a,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hallo,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hallo,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello world,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello,a,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,a,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,b,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hi,null,1970-01-01T00:00,1970-01-01T00:00:00.005,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }

  @Test
  def testRollupWithGroupId(): Unit = {
    val stream = failingDataSource(data)
      .assignTimestampsAndWatermarks(
        new TimestampAndWatermarkWithOffset
          [(Long, Int, Double, Float, String, String)](10L))
    val table = stream.toTable(tEnv,
      'rowtime.rowtime, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  GROUP_ID() AS g,
        |  GROUPING(`string`) AS gb,
        |  GROUPING(`name`) AS gc,
        |  GROUPING_ID(`string`) AS gib,
        |  GROUPING_ID(`name`) AS gic,
        |  GROUPING_ID(`string`, `name`) AS gid,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin

    val sink = new TestingAppendSink
    tEnv.sqlQuery(sql).toAppendStream[Row].addSink(sink)
    env.execute()

    val expected = Seq(
      "null,null,0,1,1,1,1,3,1970-01-01T00:00,1970-01-01T00:00:00.005,3",
      "Hello,null,0,0,1,0,1,1,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "null,null,0,1,1,1,1,3,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hello,null,0,0,1,0,1,1,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,2",
      "Hello world,b,0,0,0,0,0,0,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "null,null,0,1,1,1,1,3,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hello,a,0,0,0,0,0,0,1970-01-01T00:00,1970-01-01T00:00:00.005,2",
      "Hallo,null,0,0,1,0,1,1,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hallo,a,0,0,0,0,0,0,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello world,a,0,0,0,0,0,0,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello,a,0,0,0,0,0,0,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,0,0,1,0,1,1,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hello world,null,0,0,1,0,1,1,1970-01-01T00:00:00.015,1970-01-01T00:00:00.020,1",
      "Hi,a,0,0,0,0,0,0,1970-01-01T00:00,1970-01-01T00:00:00.005,1",
      "Hello,b,0,0,0,0,0,0,1970-01-01T00:00:00.005,1970-01-01T00:00:00.010,1",
      "Hi,null,0,0,1,0,1,1,1970-01-01T00:00,1970-01-01T00:00:00.005,1")
    assertEquals(expected.sorted, sink.getAppendResults.sorted)
  }
}

object ReuseDistinctAggMapStateForWindowAggregateITCase {

  @Parameterized.Parameters(name = "ReuseDistinctMapState={0}, StateBackend={1}")
  def parameters(): util.Collection[Array[java.lang.Object]] = {
    Seq[Array[AnyRef]](
      Array(ReuseDistinctMapStateOn, HEAP_BACKEND),
      Array(ReuseDistinctMapStateOff, HEAP_BACKEND),
      Array(ReuseDistinctMapStateOn, ROCKSDB_BACKEND),
      Array(ReuseDistinctMapStateOff, ROCKSDB_BACKEND))
  }
}
