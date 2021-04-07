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

package org.apache.flink.table.planner.runtime.harness

import java.lang.{Long => JLong}
import java.lang.{Integer => JInt}
import java.util.concurrent.ConcurrentLinkedQueue

import org.apache.flink.api.common.time.Time
import org.apache.flink.api.scala._
import org.apache.flink.streaming.api.TimeCharacteristic
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord
import org.apache.flink.table.api.config.ExecutionConfigOptions
import org.apache.flink.table.api.scala._
import org.apache.flink.table.api.scala.internal.StreamTableEnvironmentImpl
import org.apache.flink.table.api.{EnvironmentSettings, Types}
import org.apache.flink.table.planner.plan.utils.JavaUserDefinedAggFunctions.WeightedAvg
import org.apache.flink.table.planner.runtime.utils.StreamingWithStateTestBase.StateBackendMode
import org.apache.flink.table.runtime.util.BaseRowHarnessAssertor
import org.apache.flink.table.runtime.util.StreamRecordUtils.{baserow, binaryrow, retractRecord}
import org.apache.flink.types.Row
import org.junit.runner.RunWith
import org.junit.runners.Parameterized
import org.junit.{Before, Test}

import scala.collection.mutable

@RunWith(classOf[Parameterized])
class MiniBatchWindowHarnessTest(mode: StateBackendMode) extends HarnessTestBase(mode) {

  @Before
  override def before(): Unit = {
    super.before()
    val setting = EnvironmentSettings.newInstance().useBlinkPlanner().inStreamingMode().build()
    val config = new TestTableConfig
    config.getConfiguration.setBoolean(
      ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_WINDOW_AGG_ENABLED, true)
    config.getConfiguration.setLong(
      ExecutionConfigOptions.TABLE_OPTIMIZER_WINDOW_AGG_MINIBATCH_SIZE, 10L)
    this.tEnv = StreamTableEnvironmentImpl.create(env, setting, config)
  }

  @Test
  def testProcTimeTumbleWindowMiniBatchAcc(): Unit = {
    val data = new mutable.MutableList[(Long, String, Long)]
    val t = env.fromCollection(data).toTable(tEnv, 'currtime, 'b, 'c, 'proctime.proctime)
    tEnv.registerTable("T", t)

    val sql =
      """
        |SELECT
        | b, COUNT(DISTINCT c), max(currtime)
        |FROM T GROUP BY b, TUMBLE(proctime, INTERVAL '0.005' SECOND)
      """.stripMargin
    val t1 = tEnv.sqlQuery(sql)

    val queryConfig = new TestStreamQueryConfig(Time.seconds(0), Time.seconds(0))
    val testHarness = createHarnessTester(t1.toAppendStream[Row](queryConfig),
      "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(
      Array(Types.STRING, Types.LONG, Types.LONG))

    testHarness.open()

    // set Processing Time
    testHarness.setProcessingTime(1)

    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 1L: JLong, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "bbb", 10L: JLong, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 2L: JLong, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 3L: JLong, null)))

    testHarness.setProcessingTime(5)
    val expectedOutput = new ConcurrentLinkedQueue[Object]()

    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 1L: JLong)))
    expectedOutput.add(new StreamRecord(
      baserow("bbb", 1L: JLong, 1L: JLong)))

    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "bbb", 20L: JLong, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 4L: JLong, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 5L: JLong, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 6L: JLong, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "bbb", 30L: JLong, null)))

    testHarness.setProcessingTime(10)
    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 1L: JLong)))
    expectedOutput.add(new StreamRecord(
      baserow("bbb", 2L: JLong, 1L: JLong)))

    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "aaa", 7L: JLong, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "aaa", 8L: JLong, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "aaa", 9L: JLong, null)))

    testHarness.setProcessingTime(15)
    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 2L: JLong)))

    //not set processing time, so dose not emit
    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "aaa", 10L: JLong, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "bbb", 40L: JLong, null)))

    val result = testHarness.getOutput

    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, result)

    testHarness.close()
  }

  @Test
  def testProcTimeTumbleWindowMiniBatchData(): Unit = {
    val data = new mutable.MutableList[(Long, String, Int)]
    val t = env.fromCollection(data).toTable(tEnv, 'currtime, 'b, 'c, 'proctime.proctime)
    tEnv.registerTable("T", t)
    tEnv.registerFunction("weightAvgFun", new WeightedAvg)
    val sql =
      """
        |SELECT
        | b, COUNT(DISTINCT c), max(currtime), weightAvgFun(currtime, c)
        |FROM T GROUP BY b, TUMBLE(proctime, INTERVAL '0.005' SECOND)
      """.stripMargin
    val t1 = tEnv.sqlQuery(sql)

    val queryConfig = new TestStreamQueryConfig(Time.seconds(0), Time.seconds(0))
    val testHarness = createHarnessTester(t1.toAppendStream[Row](queryConfig),
      "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(
      Array(Types.STRING, Types.LONG, Types.LONG(), Types.LONG))

    testHarness.open()

    // set Processing Time
    testHarness.setProcessingTime(1)

    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 1: JInt, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "bbb", 10: JInt, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 2: JInt, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 3: JInt, null)))

    testHarness.setProcessingTime(5)
    val expectedOutput = new ConcurrentLinkedQueue[Object]()

    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 1L: JLong, 1L: JLong)))
    expectedOutput.add(new StreamRecord(
      baserow("bbb", 1L: JLong, 1L: JLong, 1L: JLong)))

    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "bbb", 20: JInt, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 4: JInt, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 5: JInt, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 6: JInt, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "bbb", 30: JInt, null)))

    testHarness.setProcessingTime(10)
    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 1L: JLong, 1L: JLong)))
    expectedOutput.add(new StreamRecord(
      baserow("bbb", 2L: JLong, 1L: JLong, 1L: JLong)))

    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "aaa", 7: JInt, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "aaa", 8: JInt, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "aaa", 9: JInt, null)))

    testHarness.setProcessingTime(15)
    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 2L: JLong, 2L: JLong)))

    //not set processing time, so dose not emit
    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "aaa", 10: JInt, null)))
    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "bbb", 40: JInt, null)))

    val result = testHarness.getOutput

    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, result)

    testHarness.close()
  }

  @Test
  def testRowTimeTumbleWindowMiniBatchAcc(): Unit = {
    val data = new mutable.MutableList[(Long, String, Long, Int)]
    env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime)
    val t = env.fromCollection(data).toTable(tEnv, 'rowtime.rowtime, 'b, 'c, 'd)
    tEnv.registerTable("T", t)

    val sql =
      """
        |SELECT
        | b, COUNT(DISTINCT c), max(d)
        |FROM T GROUP BY b, TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    val t1 = tEnv.sqlQuery(sql)

    val queryConfig = new TestStreamQueryConfig(Time.seconds(0), Time.seconds(0))
    val testHarness = createHarnessTester(t1.toAppendStream[Row](queryConfig),
      "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(
      Array(Types.STRING, Types.LONG, Types.INT()))

    testHarness.open()
    testHarness.processWatermark(1)

    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 1L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "bbb", 10L: JLong, 2: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(3L: JLong, "aaa", 2L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(4L: JLong, "aaa", 3L: JLong, 2: JInt)))

    testHarness.processWatermark(5)
    val expectedOutput = new ConcurrentLinkedQueue[Object]()

    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 2: JInt)))
    expectedOutput.add(new StreamRecord(
      baserow("bbb", 1L: JLong, 2: JInt)))

    testHarness.processElement(new StreamRecord(
      binaryrow(6L: JLong, "bbb", 20L: JLong, 2: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(6L: JLong, "aaa", 4L: JLong, 3: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(7L: JLong, "aaa", 5L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(8L: JLong, "aaa", 6L: JLong, 3: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(9L: JLong, "bbb", 30L: JLong, 2: JInt)))

    testHarness.processWatermark(10)
    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 3: JInt)))
    expectedOutput.add(new StreamRecord(
      baserow("bbb", 2L: JLong, 2: JInt)))

    testHarness.processElement(new StreamRecord(
      binaryrow(12L: JLong, "aaa", 7L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(12L: JLong, "aaa", 8L: JLong, 2: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(12L: JLong, "aaa", 9L: JLong, 3: JInt)))

    testHarness.processWatermark(15)
    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 3: JInt)))

    //not set processing time, so dose not emit
    testHarness.processElement(new StreamRecord(
      binaryrow(22L: JLong, "aaa", 10L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(22L: JLong, "bbb", 40L: JLong, 2: JInt)))

    val result = dropWatermarks(testHarness.getOutput.toArray)

    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, result)

    testHarness.close()
  }

  @Test
  def testRowTimeTumbleWindowMiniBatchData(): Unit = {
    val data = new mutable.MutableList[(Long, String, Long, Int)]
    env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime)
    val t = env.fromCollection(data).toTable(tEnv, 'rowtime.rowtime, 'b, 'c, 'd)
    tEnv.registerTable("T", t)
    tEnv.registerFunction("weightAvgFun", new WeightedAvg)
    val sql =
      """
        |SELECT
        | b, COUNT(DISTINCT c), max(d), weightAvgFun(c, d)
        |FROM T GROUP BY b, TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    val t1 = tEnv.sqlQuery(sql)

    val queryConfig = new TestStreamQueryConfig(Time.seconds(0), Time.seconds(0))
    val testHarness = createHarnessTester(t1.toAppendStream[Row](queryConfig),
      "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(
      Array(Types.STRING, Types.LONG, Types.INT(), Types.LONG))

    testHarness.open()
    testHarness.processWatermark(1)

    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 1L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "bbb", 10L: JLong, 2: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(3L: JLong, "aaa", 2L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(4L: JLong, "aaa", 3L: JLong, 2: JInt)))

    testHarness.processWatermark(5)
    val expectedOutput = new ConcurrentLinkedQueue[Object]()

    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 2: JInt, 2L: JLong)))
    expectedOutput.add(new StreamRecord(
      baserow("bbb", 1L: JLong, 2: JInt, 10L: JLong)))

    testHarness.processElement(new StreamRecord(
      binaryrow(6L: JLong, "bbb", 20L: JLong, 2: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(6L: JLong, "aaa", 4L: JLong, 3: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(7L: JLong, "aaa", 5L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(8L: JLong, "aaa", 6L: JLong, 3: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(9L: JLong, "bbb", 30L: JLong, 2: JInt)))

    testHarness.processWatermark(10)
    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 3: JInt, 5L: JLong)))
    expectedOutput.add(new StreamRecord(
      baserow("bbb", 2L: JLong, 2: JInt, 25L: JLong)))

    testHarness.processElement(new StreamRecord(
      binaryrow(12L: JLong, "aaa", 7L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(12L: JLong, "aaa", 8L: JLong, 2: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(12L: JLong, "aaa", 9L: JLong, 3: JInt)))

    testHarness.processWatermark(15)
    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 3: JInt, 8L: JLong)))

    //not set processing time, so dose not emit
    testHarness.processElement(new StreamRecord(
      binaryrow(22L: JLong, "aaa", 10L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(22L: JLong, "bbb", 40L: JLong, 2: JInt)))

    val result = dropWatermarks(testHarness.getOutput.toArray)

    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, result)

    testHarness.close()
  }

  @Test
  def testRowTimeTumbleWindowMiniBatchDataWithAllowLateness(): Unit = {
    val data = new mutable.MutableList[(Long, String, Long, Int)]
    env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime)
    tEnv.getConfig.setIdleStateRetentionTime(Time.milliseconds(5), Time.milliseconds(6))
    val t = env.fromCollection(data).toTable(tEnv, 'rowtime.rowtime, 'b, 'c, 'd)
    tEnv.registerTable("T", t)
    tEnv.registerFunction("weightAvgFun", new WeightedAvg)
    val sql =
      """
        |SELECT
        | b, COUNT(DISTINCT c), max(d), weightAvgFun(c, d)
        |FROM T GROUP BY b, TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    val t1 = tEnv.sqlQuery(sql)

    val queryConfig = new TestStreamQueryConfig(Time.milliseconds(5), Time.milliseconds(6))
    val testHarness = createHarnessTester(t1.toRetractStream[Row](queryConfig),
      "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(
      Array(Types.STRING, Types.LONG, Types.INT(), Types.LONG))

    testHarness.open()
    testHarness.processWatermark(1)

    testHarness.processElement(new StreamRecord(
      binaryrow(2L: JLong, "bbb", 10L: JLong, 2: JInt)))

    testHarness.processWatermark(5)
    val expectedOutput = new ConcurrentLinkedQueue[Object]()

    expectedOutput.add(new StreamRecord(
      baserow("bbb", 1L: JLong, 2: JInt, 10L: JLong)))

    testHarness.processElement(new StreamRecord(
      binaryrow(6L: JLong, "bbb", 20L: JLong, 2: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(9L: JLong, "bbb", 30L: JLong, 2: JInt)))

    // out of order
    testHarness.processElement(new StreamRecord(
      binaryrow(3L: JLong, "bbb", 30L: JLong, 2: JInt)))

    testHarness.processWatermark(10)
    // retract record
    expectedOutput.add(
      retractRecord("bbb", 1L: JLong, 2: JInt, 10L: JLong))
    expectedOutput.add(new StreamRecord(
      baserow("bbb", 2L: JLong, 2: JInt, 20L: JLong)))

    expectedOutput.add(new StreamRecord(
      baserow("bbb", 2L: JLong, 2: JInt, 25L: JLong)))

    testHarness.processWatermark(15)

    val result = dropWatermarks(testHarness.getOutput.toArray)

    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, result)

    testHarness.close()
  }

  @Test
  def testRowTimeTumbleWindowMiniBatchAccAllowLateness(): Unit = {
    val data = new mutable.MutableList[(Long, String, Long, Int)]
    env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime)
    tEnv.getConfig.setIdleStateRetentionTime(Time.milliseconds(5), Time.milliseconds(6))
    val t = env.fromCollection(data).toTable(tEnv, 'rowtime.rowtime, 'b, 'c, 'd)
    tEnv.registerTable("T", t)

    val sql =
      """
        |SELECT
        | b, COUNT(DISTINCT c), max(d)
        |FROM T GROUP BY b, TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    val t1 = tEnv.sqlQuery(sql)

    val queryConfig = new TestStreamQueryConfig(Time.milliseconds(5), Time.milliseconds(6))
    val testHarness = createHarnessTester(t1.toRetractStream[Row](queryConfig),
      "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(
      Array(Types.STRING, Types.LONG, Types.INT()))

    testHarness.open()
    testHarness.processWatermark(1)

    testHarness.processElement(new StreamRecord(
      binaryrow(1L: JLong, "aaa", 1L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(3L: JLong, "aaa", 2L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(4L: JLong, "aaa", 3L: JLong, 2: JInt)))

    testHarness.processWatermark(5)
    val expectedOutput = new ConcurrentLinkedQueue[Object]()

    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 2: JInt)))

    testHarness.processElement(new StreamRecord(
      binaryrow(6L: JLong, "aaa", 4L: JLong, 3: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(7L: JLong, "aaa", 5L: JLong, 1: JInt)))
    testHarness.processElement(new StreamRecord(
      binaryrow(8L: JLong, "aaa", 6L: JLong, 3: JInt)))
    // out of order
    testHarness.processElement(new StreamRecord(
      binaryrow(3L: JLong, "aaa", 30L: JLong, 10: JInt)))

    testHarness.processWatermark(10)

    // retract record
    expectedOutput.add(
      retractRecord("aaa", 3L: JLong, 2: JInt))
    expectedOutput.add(new StreamRecord(
      baserow("aaa", 4L: JLong, 10: JInt)))

    expectedOutput.add(new StreamRecord(
      baserow("aaa", 3L: JLong, 3: JInt)))

    testHarness.processWatermark(15)

    val result = dropWatermarks(testHarness.getOutput.toArray)

    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, result)

    testHarness.close()
  }
}
