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
import org.apache.flink.table.planner.runtime.stream.sql.ReuseDistinctAggMapStateITCase.{DistinctMapStateMode, PartialAggMode, PartialAggOff, PartialAggOn, ReuseDistinctMapStateOff, ReuseDistinctMapStateOn}
import org.apache.flink.table.planner.runtime.utils.StreamingWithStateTestBase.{HEAP_BACKEND, ROCKSDB_BACKEND, StateBackendMode}
import org.apache.flink.table.planner.runtime.utils.TestingRetractSink
import org.apache.flink.types.Row

import java.util

import scala.collection.Seq
import scala.collection.JavaConversions._

import org.junit.Assert.assertEquals
import org.junit.runner.RunWith
import org.junit.runners.Parameterized
import org.junit.Test

@RunWith(classOf[Parameterized])
class ReuseDistinctAggMapStateForAggregateITCase(
    partialAggMode: PartialAggMode,
    reuseMapStateMode: DistinctMapStateMode,
    backend: StateBackendMode)
  extends ReuseDistinctAggMapStateITCase(partialAggMode, reuseMapStateMode, backend) {

  val data = List(
    (1, 1d, 1f, "Hi", "a"),
    (2, 2d, 2f, "Hallo", "a"),
    (2, 2d, 2f, "Hello", "a"),
    (5, 5d, 5f, "Hello", "a"),
    (3, 3d, 3f, "Hello", "b"),
    (5, 5d, 5f, "Hello", "a"),
    (3, 3d, 3f, "Hello world", "a"),
    (4, 4d, 4f, "Hello world", "b"),
    (4, 4d, 4f, null.asInstanceOf[String], null.asInstanceOf[String]))

  @Test
  def testSimple(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') OR
        |  `string` IS NULL
        |GROUP BY `string`
      """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = List(
      "Hi,1",
      "Hallo,1",
      "Hello,3",
      "Hello world,2",
      "null,1")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testMultipleDistinctAggCall(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  COUNT(DISTINCT `float`),
        |  COUNT(DISTINCT `int`),
        |  CAST(AVG(`int`) AS INT)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY `string`
      """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = List(
      "Hi,1,1,1",
      "Hallo,1,1,2",
      "Hello,3,3,3",
      "Hello world,2,2,3")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testMultipleGroupKey(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') AND
        |  `name` IN ('a', 'b', 'c')
        |GROUP BY `string`, `name`
      """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = List(
      "Hi,a,1",
      "Hallo,a,1",
      "Hello,a,2",
      "Hello,b,1",
      "Hello world,b,1",
      "Hello world,a,1")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testAggWithFilter(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |  WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY `string`
      """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = List(
      "Hi,0",
      "Hallo,1",
      "Hello,1",
      "Hello world,1")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testGroupingSet(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |  WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`), (`name`))
      """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,1",
      "Hallo,null,1",
      "Hello world,null,2",
      "null,b,2",
      "Hello,null,3",
      "null,a,4")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testGroupingSetWithMultipleDistinctAggCall(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`),
        |  COUNT(DISTINCT `int`),
        |  CAST(AVG(`int`) AS INT)
        |FROM MyTable
        |  WHERE `string` IN (
        |    'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`),(`name`))
      """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,1,1,1",
      "Hallo,null,1,1,2",
      "Hello,null,3,3,3",
      "null,a,4,4,3",
      "Hello world,null,2,2,3",
      "null,b,2,2,3")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testGroupingSetWithAggCallWithFilterClause(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |  WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`), (`name`))
      """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,0",
      "Hallo,null,1",
      "null,a,1",
      "Hello,null,1",
      "Hello world,null,1",
      "null,b,1")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testGroupingSetWithMultipleGroupKey(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |  WHERE `string` IN (
        |    'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') AND
        |    `name` IN ('a', 'b', 'c')
        |GROUP BY GROUPING SETS ((`string`), (`name`))
      """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,1",
      "Hallo,null,1",
      "Hello,null,3",
      "null,a,4",
      "Hello world,null,2",
      "null,b,2")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testGroupingSetWithGroupId(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`), (`name`))
          """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hallo,null,0,0,1,0,1,1,1",
      "Hi,null,0,0,1,0,1,1,1",
      "Hello world,null,0,0,1,0,1,1,2",
      "null,b,0,1,0,1,0,2,2",
      "Hello,null,0,0,1,0,1,1,3",
      "null,a,0,1,0,1,0,2,4")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testCube(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`), (`name`))
          """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,1",
      "Hi,a,1",
      "Hallo,a,1",
      "Hallo,null,1",
      "Hello,a,2",
      "Hello,b,1",
      "Hello world,a,1",
      "Hello world,null,2",
      "null,b,2",
      "Hello,null,3",
      "null,a,4",
      "null,null,5",
      "Hello world,b,1")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testCubeWithMultipleDistinctAggCall(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`),
        |  COUNT(DISTINCT `int`),
        |  CAST(AVG(`int`) AS INT)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`),(`name`))
          """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,1,1,1",
      "Hi,a,1,1,1",
      "Hallo,a,1,1,2",
      "Hallo,null,1,1,2",
      "Hello,b,1,1,3",
      "Hello,a,2,2,4",
      "Hello world,a,1,1,3",
      "null,b,2,2,3",
      "Hello world,null,2,2,3",
      "Hello world,b,1,1,4",
      "Hello,null,3,3,3",
      "null,null,5,5,3",
      "null,a,4,4,3")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testCubeWithAggCallWithFilterClause(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`), (`name`))
          """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,a,0",
      "null,a,1",
      "Hello,null,1",
      "Hi,null,0",
      "Hallo,a,1",
      "Hallo,null,1",
      "Hello,a,1",
      "Hello,b,0",
      "null,null,2",
      "Hello world,b,1",
      "Hello world,a,0",
      "Hello world,null,1",
      "null,b,1")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testCubeWithMultipleGroupKey(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') AND
        |  `name` IN ('a', 'b', 'c')
        |GROUP BY CUBE ((`string`), (`name`))
          """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,1",
      "Hi,a,1",
      "Hallo,a,1",
      "Hallo,null,1",
      "Hello,a,2",
      "Hello world,a,1",
      "Hello world,null,2",
      "null,b,2",
      "Hello,null,3",
      "null,a,4",
      "Hello world,b,1",
      "null,null,5",
      "Hello,b,1")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testCubeWithGroupId(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`), (`name`))
          """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,0,0,1,0,1,1,1",
      "Hi,a,0,0,0,0,0,0,1",
      "Hallo,a,0,0,0,0,0,0,1",
      "Hallo,null,0,0,1,0,1,1,1",
      "Hello,a,0,0,0,0,0,0,2",
      "Hello,b,0,0,0,0,0,0,1",
      "Hello world,a,0,0,0,0,0,0,1",
      "Hello world,null,0,0,1,0,1,1,2",
      "null,b,0,1,0,1,0,2,2",
      "Hello,null,0,0,1,0,1,1,3",
      "null,a,0,1,0,1,0,2,4",
      "Hello world,b,0,0,0,0,0,0,1",
      "null,null,0,1,1,1,1,3,5")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testRollup(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`), (`name`))
          """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hallo,a,1",
      "Hallo,null,1",
      "Hello,a,2",
      "Hi,null,1",
      "Hi,a,1",
      "Hello,b,1",
      "Hello world,a,1",
      "Hello world,null,2",
      "Hello,null,3",
      "null,null,5",
      "Hello world,b,1")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testRollupWithMultipleDistinctAggCall(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`),
        |  COUNT(DISTINCT `int`),
        |  CAST(AVG(`int`) AS INT)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`),(`name`))
          """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,1,1,1",
      "Hi,a,1,1,1",
      "Hallo,a,1,1,2",
      "Hallo,null,1,1,2",
      "Hello,b,1,1,3",
      "Hello,a,2,2,4",
      "Hello world,a,1,1,3",
      "Hello world,null,2,2,3",
      "Hello world,b,1,1,4",
      "Hello,null,3,3,3",
      "null,null,5,5,3")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testRollupWithAggCallWithFilterClause(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`), (`name`))
          """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,0",
      "Hi,a,0",
      "Hello,null,1",
      "Hallo,a,1",
      "Hallo,null,1",
      "Hello,a,1",
      "Hello,b,0",
      "Hello world,a,0",
      "Hello world,null,1",
      "null,null,2",
      "Hello world,b,1")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testRollupWithMultipleGroupKey(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
    tEnv.registerTable("MyTable", table)

    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') AND
        |  `name` IN ('a', 'b', 'c')
        |GROUP BY ROLLUP ((`string`), (`name`))
          """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,1",
      "Hi,a,1",
      "Hello,a,2",
      "Hallo,a,1",
      "Hallo,null,1",
      "Hello,b,1",
      "Hello world,a,1",
      "Hello world,null,2",
      "Hello,null,3",
      "null,null,5",
      "Hello world,b,1")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }

  @Test
  def testRollupWithGroupId(): Unit = {
    val stream = failingDataSource(data)
    val table = stream.toTable(tEnv, 'int, 'double, 'float, 'string, 'name)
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`), (`name`))
          """.stripMargin

    val result = tEnv.sqlQuery(sql).toRetractStream[Row]
    val sink = new TestingRetractSink
    result.addSink(sink).setParallelism(1)
    env.execute()

    val expected = Seq(
      "Hi,null,0,0,1,0,1,1,1",
      "Hi,a,0,0,0,0,0,0,1",
      "Hello,a,0,0,0,0,0,0,2",
      "Hallo,a,0,0,0,0,0,0,1",
      "Hallo,null,0,0,1,0,1,1,1",
      "Hello,b,0,0,0,0,0,0,1",
      "Hello world,a,0,0,0,0,0,0,1",
      "Hello world,null,0,0,1,0,1,1,2",
      "Hello,null,0,0,1,0,1,1,3",
      "null,null,0,1,1,1,1,3,5",
      "Hello world,b,0,0,0,0,0,0,1")
    assertEquals(expected.sorted, sink.getRetractResults.sorted)
  }
}

object ReuseDistinctAggMapStateForAggregateITCase {

  @Parameterized.Parameters(name = "PartialAgg={0}, ReuseDistinctMapState={1}, StateBackend={2}")
  def parameters(): util.Collection[Array[java.lang.Object]] = {

    Seq[Array[AnyRef]](
      Array(PartialAggOn, ReuseDistinctMapStateOn, HEAP_BACKEND),
      Array(PartialAggOn, ReuseDistinctMapStateOff, HEAP_BACKEND),
      Array(PartialAggOn, ReuseDistinctMapStateOn, ROCKSDB_BACKEND),
      Array(PartialAggOn, ReuseDistinctMapStateOff, ROCKSDB_BACKEND),
      Array(PartialAggOff, ReuseDistinctMapStateOn, HEAP_BACKEND),
      Array(PartialAggOff, ReuseDistinctMapStateOff, HEAP_BACKEND),
      Array(PartialAggOff, ReuseDistinctMapStateOn, ROCKSDB_BACKEND),
      Array(PartialAggOff, ReuseDistinctMapStateOff, ROCKSDB_BACKEND)
    )
  }
}
