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

package org.apache.flink.table.planner.plan.stream.table

import java.sql.Timestamp

import org.apache.flink.api.scala._
import org.apache.flink.table.api.config.{ExecutionConfigOptions, OptimizerConfigOptions}
import org.apache.flink.table.api.scala._
import org.apache.flink.table.api.{Session, Slide, Tumble}
import org.apache.flink.table.planner.plan.utils.JavaUserDefinedAggFunctions.{WeightedAvg, WeightedAvgWithMerge}
import org.apache.flink.table.planner.utils.{AggregatePhaseStrategy, EmptyTableAggFunc, StreamTableTestUtil, TableTestBase}
import org.junit.{Before, Test}

class TwoStageGroupWindowTest extends TableTestBase {

  private var util: StreamTableTestUtil = _
  @Before
  def before(): Unit = {
    util = streamTestUtil()
    util.getTableEnv.getConfig.getConfiguration.setBoolean(
      ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_WINDOW_AGG_ENABLED, true)
    util.getTableEnv.getConfig.getConfiguration.setString(
      OptimizerConfigOptions.TABLE_OPTIMIZER_WINDOW_AGG_PHASE_STRATEGY,
      AggregatePhaseStrategy.TWO_PHASE.toString)
  }

  @Test
  def testEventTimeTumblingGroupWindowOverTime(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'rowtime.rowtime, 'int, 'string)

    val windowedTable = table
      .window(Tumble over 5.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('string, 'int.count)
    util.verifyPlan(windowedTable)
  }

  @Test
  def testEventTimeTumblingGroupWindowOverTimeInSelect(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'rowtime.rowtime, 'int, 'string)

    val windowedTable = table
      .window(Tumble over 5.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('string, 'int.avg)
    util.verifyPlan(windowedTable)
  }

  @Test
  def testEventTimeTumblingGroupWindowWithUdAgg(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1",'long, 'int, 'string, 'rowtime.rowtime)

    val weightedAvg = new WeightedAvgWithMerge

    val windowedTable = table
      .window(Tumble over 5.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('string, weightedAvg('long, 'int))
    util.verifyPlan(windowedTable)
  }

  @Test
  def testEventTimeSlidingGroupWindowOverTime(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'long, 'int, 'string, 'rowtime.rowtime)

    val windowedTable = table
      .window(Slide over 8.millis every 10.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('string, 'int.count)
    util.verifyPlan(windowedTable)
  }

  @Test
  def testEventTimeSlidingGroupWindowOverCount(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'rowtime.rowtime, 'int, 'string)

    val windowedTable = table
      .window(Slide over 8.millis every 10.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('string, 'int.count)
    util.verifyPlan(windowedTable)
  }

  @Test
  def testEventTimeSlidingGroupWindowWithUdAgg(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'long, 'int, 'string, 'rowtime.rowtime)

    val weightedAvg = new WeightedAvgWithMerge

    val windowedTable = table
      .window(Slide over 8.millis every 10.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('string, weightedAvg('long, 'int))
    util.verifyPlan(windowedTable)
  }

  @Test
  def testEventTimeSessionGroupWindowOverTime(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'rowtime.rowtime, 'int, 'string)

    val windowedTable = table
      .window(Session withGap 7.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('string, 'int.count)
    util.verifyPlan(windowedTable)
  }

  @Test
  def testEventTimeSessionGroupWindowWithUdAgg(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'long, 'int, 'string, 'rowtime.rowtime)

    val weightedAvg = new WeightedAvgWithMerge

    val windowedTable = table
      .window(Session withGap 7.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('string, weightedAvg('long, 'int))
    util.verifyPlan(windowedTable)
  }

  @Test
  def testAllEventTimeTumblingGroupWindowOverTime(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'long, 'int, 'string, 'rowtime.rowtime)

    val windowedTable = table
      .window(Tumble over 5.millis on 'rowtime as 'w)
      .groupBy('w)
      .select('int.count)
    util.verifyPlan(windowedTable)
  }

  @Test
  def testAllEventTimeTumblingGroupWindowOverCount(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'rowtime.rowtime, 'int, 'string)

    val windowedTable = table
      .window(Tumble over 5.millis on 'rowtime as 'w)
      .groupBy('w)
      .select('int.count)
    util.verifyPlan(windowedTable)
  }

  @Test
  def testAllEventTimeSlidingGroupWindowOverTime(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'long, 'int, 'string, 'rowtime.rowtime)

    val windowedTable = table
      .window(Slide over 8.millis every 10.millis on 'rowtime as 'w)
      .groupBy('w)
      .select('int.count)

    util.verifyPlan(windowedTable)
  }

  @Test
  def testAllEventTimeSlidingGroupWindowOverCount(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'rowtime.rowtime, 'int, 'string)

    val windowedTable = table
      .window(Slide over 8.millis every 10.millis on 'rowtime as 'w)
      .groupBy('w)
      .select('int.count)

    util.verifyPlan(windowedTable)
  }

  @Test
  def testAllEventTimeSessionGroupWindowOverTime(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'rowtime.rowtime, 'int, 'string)

    val windowedTable = table
      .window(Session withGap 7.millis on 'rowtime as 'w)
      .groupBy('w)
      .select('int.count)

    util.verifyPlan(windowedTable)
  }

  @Test
  def testTumbleWindowStartEnd(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'long, 'int, 'string, 'rowtime.rowtime)

    val windowedTable = table
      .window(Tumble over 5.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('string, 'int.count, 'w.start, 'w.end)

    util.verifyPlan(windowedTable)
  }

  @Test
  def testSlideWindowStartEnd(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'long, 'int, 'string, 'rowtime.rowtime)

    val windowedTable = table
      .window(Slide over 10.millis every 5.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('string, 'int.count, 'w.start, 'w.end)

    util.verifyPlan(windowedTable)
  }

  @Test
  def testSessionWindowStartWithTwoEnd(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'rowtime.rowtime, 'int, 'string)

    val windowedTable = table
      .window(Session withGap 3.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('w.end as 'we1, 'string, 'int.count as 'cnt, 'w.start as 'ws, 'w.end as 'we2)

    util.verifyPlan(windowedTable)
  }

  @Test
  def testTumbleWindowWithDuplicateAggsAndProps(): Unit = {
    val table = util.addDataStream[(Long, Int, String)](
      "T1", 'rowtime.rowtime, 'int, 'string)

    val windowedTable = table
      .window(Tumble over 5.millis on 'rowtime as 'w)
      .groupBy('w, 'string)
      .select('string, 'int.sum + 1 as 's1, 'int.sum + 3 as 's2, 'w.start as 'x, 'w.start as 'x2,
        'w.end as 'x3, 'w.end)

    util.verifyPlan(windowedTable)
  }

  @Test
  def testDecomposableAggFunctions(): Unit = {
    val table = util.addDataStream[(Long, Int, String, Long)](
      "T1", 'rowtime.rowtime, 'a, 'b, 'c)

    val windowedTable = table
      .window(Tumble over 15.minutes on 'rowtime as 'w)
      .groupBy('w)
      .select('c.varPop, 'c.varSamp, 'c.stddevPop, 'c.stddevSamp, 'w.start, 'w.end)

    util.verifyPlan(windowedTable)
  }

  @Test
  def testWindowAggregateWithDifferentWindows(): Unit = {
    // This test ensures that the LogicalWindowTableAggregate node's digest contains the window
    // specs. This allows the planner to make the distinction between similar aggregations using
    // different windows (see FLINK-15577).
    val table = util.addTableSource[(Timestamp, Long, Int)]('ts.rowtime, 'a, 'b)
    val emptyFunc = new EmptyTableAggFunc

    val tableWindow1hr = table
      .window(Slide over 1.hour every 1.hour on 'ts as 'w1)
      .groupBy('w1)
      .flatAggregate(emptyFunc('a, 'b))
      .select(1)

    val tableWindow2hr = table
      .window(Slide over 2.hour every 1.hour on 'ts as 'w1)
      .groupBy('w1)
      .flatAggregate(emptyFunc('a, 'b))
      .select(1)

    val unionTable = tableWindow1hr.unionAll(tableWindow2hr)

    util.verifyPlan(unionTable)
  }
}
