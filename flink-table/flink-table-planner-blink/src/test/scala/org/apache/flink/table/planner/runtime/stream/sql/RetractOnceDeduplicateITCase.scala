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
import org.apache.flink.table.api.config.ExecutionConfigOptions.{
  TABLE_EXEC_MINIBATCH_DEDUPLICATE_ENABLED, TABLE_EXEC_MINIBATCH_DEDUPLICATE_SIZE,
  TABLE_EXEC_MINIBATCH_DEDUPLICATE_EMIT_UPDATE_PER_RECORD_ENABLED}
import org.apache.flink.table.api.scala._
import org.apache.flink.table.planner.runtime.utils.StreamingWithStateTestBase.StateBackendMode
import org.apache.flink.table.planner.runtime.utils._
import org.apache.flink.types.Row
import org.junit.Assert._
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.Parameterized

import scala.collection.mutable

@RunWith(classOf[Parameterized])
class RetractOnceDeduplicateITCase(state: StateBackendMode)
  extends StreamingWithStateTestBase(state) {

  lazy val rowtimeTestData = new mutable.MutableList[(Int, Long, String)]
  rowtimeTestData.+=((1, 1L, "Hi"))
  rowtimeTestData.+=((1, 3L, "Hello"))
  rowtimeTestData.+=((1, 2L, "Hello world"))
  rowtimeTestData.+=((2, 3L, "I am fine."))
  rowtimeTestData.+=((2, 6L, "Comment#1"))
  rowtimeTestData.+=((3, 5L, "Comment#2"))
  rowtimeTestData.+=((3, 4L, "Comment#2"))
  rowtimeTestData.+=((4, 4L, "Comment#3"))

  override def before(): Unit = {
    super.before()
    // Fixed input order
    env.setParallelism(1)
    tEnv.getConfig.getConfiguration.setBoolean(TABLE_EXEC_MINIBATCH_DEDUPLICATE_ENABLED, true)
    tEnv.getConfig.getConfiguration.
      setBoolean(TABLE_EXEC_MINIBATCH_DEDUPLICATE_EMIT_UPDATE_PER_RECORD_ENABLED, true)
    tEnv.getConfig.getConfiguration.setLong(TABLE_EXEC_MINIBATCH_DEDUPLICATE_SIZE, 3L)
  }

  @Test
  def testFirstRowOnRowtimeWithRetractOnceMiniBatch(): Unit = {
    val t = env.fromCollection(rowtimeTestData)
      .assignTimestampsAndWatermarks(new RowtimeExtractor)
      .toTable(tEnv, 'a, 'b, 'c, 'rowtime.rowtime)
    tEnv.registerTable("T", t)

    val sql =
      """
        | SELECT a, b, c, rowtime
        | FROM (
        |   SELECT *,
        |     ROW_NUMBER() OVER (PARTITION BY a ORDER BY rowtime) as rowNum
        |   FROM T
        | )
        | WHERE rowNum = 1
      """.stripMargin

    val sink = new TestingRetractSink
    tEnv.sqlQuery(sql).toRetractStream[Row].addSink(sink)
    env.execute()

    val expected = List(
      "(true,1,1,Hi,1970-01-01T00:00:00.001)",
      "(true,2,3,I am fine.,1970-01-01T00:00:00.003)",
      "(true,3,5,Comment#2,1970-01-01T00:00:00.005)",
      "(false,3,5,Comment#2,1970-01-01T00:00:00.005)",
      "(true,3,4,Comment#2,1970-01-01T00:00:00.004)",
      "(true,4,4,Comment#3,1970-01-01T00:00:00.004)")
    assertEquals(expected.sorted, sink.getRawResults.sorted)
  }

  @Test
  def testLastRowOnRowtimeWithRetractOnceMiniBatch(): Unit = {
    val t = env.fromCollection(rowtimeTestData)
      .assignTimestampsAndWatermarks(new RowtimeExtractor)
      .toTable(tEnv, 'a, 'b, 'c, 'rowtime.rowtime)
    tEnv.registerTable("T", t)

    val sql =
      """
        | SELECT a, b, c, rowtime
        | FROM (
        |   SELECT *,
        |     ROW_NUMBER() OVER (PARTITION BY b ORDER BY rowtime DESC) as rowNum
        |   FROM T
        | )
        | WHERE rowNum = 1
      """.stripMargin

    val sink = new TestingRetractSink
    tEnv.sqlQuery(sql).toRetractStream[Row].addSink(sink)
    env.execute()

    val expected = List(
      "(true,1,1,Hi,1970-01-01T00:00:00.001)",
      "(true,1,3,Hello,1970-01-01T00:00:00.003)",
      "(true,1,2,Hello world,1970-01-01T00:00:00.002)",
      "(false,1,3,Hello,1970-01-01T00:00:00.003)",
      "(true,2,3,I am fine.,1970-01-01T00:00:00.003)",
      "(true,2,6,Comment#1,1970-01-01T00:00:00.006)",
      "(true,3,5,Comment#2,1970-01-01T00:00:00.005)",
      "(true,4,4,Comment#3,1970-01-01T00:00:00.004)")
    assertEquals(expected.sorted, sink.getRawResults.sorted)
  }
}
