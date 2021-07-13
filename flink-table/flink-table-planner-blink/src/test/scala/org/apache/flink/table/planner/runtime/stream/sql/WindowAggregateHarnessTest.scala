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

import org.apache.flink.api.common.time.Time
import org.apache.flink.api.scala._
import org.apache.flink.streaming.api.watermark.Watermark
import org.apache.flink.table.api.config.ExecutionConfigOptions.TABLE_EXEC_WINDOW_AGG_RETRACT_INPUT_STREAM_ENABLED
import org.apache.flink.table.api.scala._
import org.apache.flink.table.api.scala.internal.StreamTableEnvironmentImpl
import org.apache.flink.table.api.{EnvironmentSettings, Types}
import org.apache.flink.table.planner.runtime.harness.HarnessTestBase
import org.apache.flink.table.planner.runtime.utils.StreamingWithStateTestBase.StateBackendMode
import org.apache.flink.types.Row
import org.apache.flink.table.runtime.util.BaseRowHarnessAssertor
import org.apache.flink.table.runtime.util.StreamRecordUtils.{record, retractRecord}

import org.junit.{Assert, Before, Test}
import org.junit.runner.RunWith
import org.junit.runners.Parameterized

import java.lang.{Long => JLong}
import java.util.concurrent.ConcurrentLinkedQueue

import scala.collection.mutable

@RunWith(classOf[Parameterized])
class WindowAggregateHarnessTest(mode: StateBackendMode) extends HarnessTestBase(mode) {

  @Before
  override def before(): Unit = {
    super.before()
    val setting = EnvironmentSettings.newInstance().useBlinkPlanner().inStreamingMode().build()
    val config = new TestTableConfig
    this.tEnv = StreamTableEnvironmentImpl.create(env, setting, config)
  }

  @Test
  def testWindowAggWithRetractRecord(): Unit = {
    tEnv.getConfig.getConfiguration.setBoolean(
      TABLE_EXEC_WINDOW_AGG_RETRACT_INPUT_STREAM_ENABLED, true)
    val data = new mutable.MutableList[(Long, String)]
    val table = env.fromCollection(data).toTable(tEnv, 'rowtime.rowtime, 'string)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT `string`, COUNT(1) AS cnt FROM
        | (
        | SELECT rowtime, `string`
        | FROM (
        |  SELECT *,
        |  ROW_NUMBER() OVER (PARTITION BY `string` ORDER BY rowtime DESC) as rowNum
        |   FROM T1
        | )
        | WHERE rowNum = 1
        |)
        |GROUP BY `string`, TUMBLE(rowtime, INTERVAL '0.005' SECOND)
        |""".stripMargin

    val t1 = tEnv.sqlQuery(sql)

    val queryConfig = new TestStreamQueryConfig(
      Time.milliseconds(0),
      Time.milliseconds(0))

    var testHarness = createHarnessTester(
      t1.toRetractStream[Row](queryConfig), "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(Array(Types.STRING, Types.LONG))

    // The following input data is not same with deduplicate output data,
    // only test WindowOperator behavior
    testHarness.open()
    testHarness.processElement(record("Hi", 1L: JLong))
    testHarness.processElement(record("Hello", 2L: JLong))
    testHarness.processElement(record("Hello", 4L: JLong))
    testHarness.processElement(retractRecord("Hi", 1L: JLong))
    testHarness.processElement(retractRecord("Hello world", 1L: JLong))
    // no output because watermark does not come yet
    Assert.assertTrue(testHarness.getOutput.isEmpty)
    // watermark 5 trigger window emit
    testHarness.processWatermark(new Watermark(5L))
    val expectedOutput = new ConcurrentLinkedQueue[Object]()
    expectedOutput.add(record("Hi", 0L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    // count of `Hello world` is -1 because only receive a retract message under the key
    expectedOutput.add(record("Hello world", -1L: JLong))
    expectedOutput.add(new Watermark(5L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)

    // the data is late, which will be discarded by window operator
    testHarness.processElement(retractRecord("Hello", 4L: JLong))
    testHarness.processElement(record("Hello world", 8L: JLong))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)
    val snapshot = testHarness.snapshot(0L: JLong, 0)
    testHarness.close()

    // test snapshot
    testHarness = createHarnessTester(t1.toRetractStream[Row](queryConfig), "GroupWindowAggregate")
    testHarness.setup()
    testHarness.initializeState(snapshot)
    testHarness.open()
    testHarness.processElement(record("Hello world", 9L: JLong))
    testHarness.processWatermark(new Watermark(10))
    expectedOutput.clear()
    expectedOutput.add(record("Hello world", 2L: JLong))
    expectedOutput.add(new Watermark(10L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)
    testHarness.close()
  }

  @Test
  def testCumulateWindowWithProctime(): Unit = {
    val data = new mutable.MutableList[(String)]
    val table = env.fromCollection(data).toTable(tEnv, 'string, 'proctime.proctime)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT
        |`string`,
        |COUNT(1) AS cnt
        |FROM T1
        |GROUP BY
        |  `string`,
        |  CUMULATE(proctime, INTERVAL '0.002' SECOND, INTERVAL '0.010' SECOND)
        |""".stripMargin

    val t1 = tEnv.sqlQuery(sql)

    val queryConfig = new TestStreamQueryConfig(
      Time.milliseconds(0),
      Time.milliseconds(0))

    var testHarness = createHarnessTester(
      t1.toRetractStream[Row](queryConfig), "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(Array(Types.STRING, Types.LONG))
    testHarness.open()

    // timestamp is ignored in processing time
    testHarness.setProcessingTime(1L)
    testHarness.processElement(record("Hi"))

    testHarness.setProcessingTime(2L)
    testHarness.processElement(record("Hello"))
    testHarness.processElement(record("Hello world"))
    testHarness.processElement(record("Hi"))
    testHarness.processElement(record("Hello"))

    val expectedOutput = new ConcurrentLinkedQueue[Object]()
    expectedOutput.add(record("Hi", 1L: JLong))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)

    testHarness.setProcessingTime(3L)
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello world", 1L: JLong))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)

    testHarness.setProcessingTime(8L)
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello world", 1L: JLong))
    expectedOutput.add(record("Hello world", 1L: JLong))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)

    val snapshot = testHarness.snapshot(0L: JLong, 0)
    testHarness.close()

    // test snapshot
    testHarness = createHarnessTester(t1.toRetractStream[Row](queryConfig), "GroupWindowAggregate")
    testHarness.setup()
    testHarness.initializeState(snapshot)
    testHarness.open()

    testHarness.setProcessingTime(10L)
    expectedOutput.clear()
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello world", 1L: JLong))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)
    testHarness.close()
  }

  @Test
  def testCumulateWindowWithRowtime(): Unit = {
    val data = new mutable.MutableList[(Long, String)]
    val table = env.fromCollection(data).toTable(tEnv, 'rowtime.rowtime, 'string)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT
        |`string`,
        |COUNT(1) AS cnt
        |FROM T1
        |GROUP BY
        |  `string`,
        |  CUMULATE(rowtime, INTERVAL '0.001' SECOND, INTERVAL '0.005' SECOND)
        |""".stripMargin

    val t1 = tEnv.sqlQuery(sql)

    val queryConfig = new TestStreamQueryConfig(
      Time.milliseconds(0),
      Time.milliseconds(0))

    var testHarness = createHarnessTester(
      t1.toRetractStream[Row](queryConfig), "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(Array(Types.STRING, Types.LONG))
    testHarness.open()
    testHarness.processElement(record( 1L: JLong, "Hi"))
    testHarness.processElement(record(2L: JLong, "Hello"))
    testHarness.processWatermark(new Watermark(3L))
    val expectedOutput = new ConcurrentLinkedQueue[Object]()
    expectedOutput.add(record("Hi", 1L: JLong))
    expectedOutput.add(record("Hi", 1L: JLong))
    expectedOutput.add(record("Hi", 1L: JLong))
    expectedOutput.add(record("Hello", 1L: JLong))
    expectedOutput.add(record("Hello", 1L: JLong))
    expectedOutput.add(new Watermark(3L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)

    // does not drop the late data, the following window result would be effected by this late data
    testHarness.processElement(record(2L: JLong, "Hello world"))
    // does not drop the late data, the following window result would be effected by this late data
    testHarness.processElement(record(2L: JLong, "Hi"))
    testHarness.processElement(record(4L: JLong, "Hello"))
    // watermark 4 trigger window emit
    testHarness.processWatermark(new Watermark(4L))
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello world", 1L: JLong))
    expectedOutput.add(new Watermark(4L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)

    // the data is too late (watermark already pass maxsize),
    // the following window result would not be effected by this late data!
    testHarness.processElement(record(4L: JLong, "Hello world"))
    testHarness.processElement(record(8L: JLong, "Hello world"))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)
    val snapshot = testHarness.snapshot(0L: JLong, 0)
    testHarness.close()

    // test snapshot
    testHarness = createHarnessTester(t1.toRetractStream[Row](queryConfig), "GroupWindowAggregate")
    testHarness.setup()
    testHarness.initializeState(snapshot)
    testHarness.open()
    testHarness.processElement(record(9L: JLong, "Hello world"))
    testHarness.processWatermark(new Watermark(10))
    expectedOutput.clear()
    expectedOutput.add(record("Hello world", 1L: JLong))
    expectedOutput.add(record("Hello world", 2L: JLong))
    expectedOutput.add(new Watermark(10L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)
    testHarness.close()
  }

  @Test
  def testCumulateWindowWithRowtimeHasAllowLateness(): Unit = {
    val data = new mutable.MutableList[(Long, String)]
    val table = env.fromCollection(data).toTable(tEnv, 'rowtime.rowtime, 'string)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT
        |`string`,
        |COUNT(1) AS cnt
        |FROM T1
        |GROUP BY
        |  `string`,
        |  CUMULATE(rowtime, INTERVAL '0.001' SECOND, INTERVAL '0.005' SECOND)
        |""".stripMargin

    val t1 = tEnv.sqlQuery(sql)

    // wait 10 millisecond for late elements
    val queryConfig = new TestStreamQueryConfig(
      Time.milliseconds(5),
      Time.milliseconds(10))

    val testHarness = createHarnessTester(
      t1.toRetractStream[Row](queryConfig), "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(Array(Types.STRING, Types.LONG))
    testHarness.open()
    testHarness.processWatermark(new Watermark(5L))
    val expectedOutput = new ConcurrentLinkedQueue[Object]()
    expectedOutput.add(new Watermark(5L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)

    // the data would be count in because allow lateness lateness
    testHarness.processElement(record(4L: JLong, "Hello world"))
    testHarness.processWatermark(new Watermark(10L))
    expectedOutput.add(record("Hello world", 1L: JLong))
    expectedOutput.add(new Watermark(10L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)
    testHarness.close()
  }

  @Test
  def testInfiniteCumulateWindowWithRowtime(): Unit = {
    val data = new mutable.MutableList[(Long, String)]
    val table = env.fromCollection(data).toTable(tEnv, 'rowtime.rowtime, 'string)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT
        |`string`,
        |COUNT(1) AS cnt
        |FROM T1
        |GROUP BY
        |  `string`,
        |  INFINITE_CUMULATE(rowtime, INTERVAL '0.001' SECOND)
        |""".stripMargin

    val t1 = tEnv.sqlQuery(sql)

    val queryConfig = new TestStreamQueryConfig(
      Time.milliseconds(0),
      Time.milliseconds(0))

    var testHarness = createHarnessTester(
      t1.toRetractStream[Row](queryConfig), "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(Array(Types.STRING, Types.LONG))
    testHarness.open()
    testHarness.processElement(record( 1L: JLong, "Hi"))
    testHarness.processElement(record(2L: JLong, "Hello"))
    testHarness.processWatermark(new Watermark(3L))
    val expectedOutput = new ConcurrentLinkedQueue[Object]()
    expectedOutput.add(record("Hi", 1L: JLong))
    expectedOutput.add(record("Hi", 1L: JLong))
    expectedOutput.add(record("Hi", 1L: JLong))
    expectedOutput.add(record("Hello", 1L: JLong))
    expectedOutput.add(record("Hello", 1L: JLong))
    expectedOutput.add(new Watermark(3L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)

    // does not drop the late data, the following window result would be effected by this late data
    testHarness.processElement(record(2L: JLong, "Hello world"))
    // does not drop the late data, the following window result would be effected by this late data
    testHarness.processElement(record(2L: JLong, "Hi"))
    testHarness.processElement(record(4L: JLong, "Hello"))
    // watermark 4 trigger window emit
    testHarness.processWatermark(new Watermark(4L))
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello world", 1L: JLong))
    expectedOutput.add(new Watermark(4L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)

    testHarness.processElement(record(4L: JLong, "Hello world"))
    testHarness.processElement(record(8L: JLong, "Hello world"))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)
    val snapshot = testHarness.snapshot(0L: JLong, 0)
    testHarness.close()

    // test snapshot
    testHarness = createHarnessTester(t1.toRetractStream[Row](queryConfig), "GroupWindowAggregate")
    testHarness.setup()
    testHarness.initializeState(snapshot)
    testHarness.open()
    testHarness.processElement(record(9L: JLong, "Hello world"))
    testHarness.processWatermark(new Watermark(10))
    expectedOutput.clear()
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello world", 2L: JLong))
    expectedOutput.add(record("Hello world", 2L: JLong))
    expectedOutput.add(record("Hello world", 2L: JLong))
    expectedOutput.add(record("Hello world", 3L: JLong))
    expectedOutput.add(record("Hello world", 4L: JLong))
    expectedOutput.add(record("Hello world", 4L: JLong))
    expectedOutput.add(new Watermark(10L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)
    testHarness.close()
  }

  @Test
  def testDynamicCumulateWindowWithRowtime(): Unit = {
    val data = new mutable.MutableList[(Long, String)]
    val table = env.fromCollection(data).toTable(tEnv, 'rowtime.rowtime, 'string)
    tEnv.registerTable("T1", table)

    val sql =
      """
        |SELECT
        |`string`,
        |COUNT(1) AS cnt
        |FROM T1
        |GROUP BY
        |  `string`,
        |  DYNAMIC_CUMULATE(rowtime, INTERVAL '0.001' SECOND, INTERVAL '0.005' SECOND)
        |""".stripMargin

    val t1 = tEnv.sqlQuery(sql)

    val queryConfig = new TestStreamQueryConfig(
      Time.milliseconds(0),
      Time.milliseconds(0))

    var testHarness = createHarnessTester(
      t1.toRetractStream[Row](queryConfig), "GroupWindowAggregate")
    val assertor = new BaseRowHarnessAssertor(Array(Types.STRING, Types.LONG))
    testHarness.open()
    testHarness.processElement(record( 1L: JLong, "Hi"))
    testHarness.processElement(record(2L: JLong, "Hello"))
    testHarness.processWatermark(new Watermark(3L))
    val expectedOutput = new ConcurrentLinkedQueue[Object]()
    expectedOutput.add(record("Hi", 1L: JLong))
    expectedOutput.add(record("Hi", 1L: JLong))
    expectedOutput.add(record("Hi", 1L: JLong))
    expectedOutput.add(record("Hello", 1L: JLong))
    expectedOutput.add(record("Hello", 1L: JLong))
    expectedOutput.add(new Watermark(3L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)

    // does not drop the late data, the following window result would be effected by this late data
    testHarness.processElement(record(2L: JLong, "Hello world"))
    // does not drop the late data, the following window result would be effected by this late data
    testHarness.processElement(record(2L: JLong, "Hi"))
    testHarness.processElement(record(4L: JLong, "Hello"))
    // watermark 4 trigger window emit
    testHarness.processWatermark(new Watermark(4L))
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello world", 1L: JLong))
    expectedOutput.add(new Watermark(4L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)

    testHarness.processElement(record(4L: JLong, "Hello world"))
    testHarness.processElement(record(8L: JLong, "Hello world"))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)
    val snapshot = testHarness.snapshot(0L: JLong, 0)
    testHarness.close()

    // test snapshot
    testHarness = createHarnessTester(t1.toRetractStream[Row](queryConfig), "GroupWindowAggregate")
    testHarness.setup()
    testHarness.initializeState(snapshot)
    testHarness.open()
    testHarness.processElement(record(9L: JLong, "Hello world"))
    testHarness.processWatermark(new Watermark(10))
    expectedOutput.clear()
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hi", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello", 2L: JLong))
    expectedOutput.add(record("Hello world", 2L: JLong))
    expectedOutput.add(record("Hello world", 2L: JLong))
    expectedOutput.add(record("Hello world", 2L: JLong))
    expectedOutput.add(record("Hello world", 3L: JLong))
    expectedOutput.add(record("Hello world", 4L: JLong))
    expectedOutput.add(record("Hello world", 4L: JLong))
    expectedOutput.add(new Watermark(10L))
    assertor.assertOutputEqualsSorted("result mismatch", expectedOutput, testHarness.getOutput)
    testHarness.close()
  }
}
