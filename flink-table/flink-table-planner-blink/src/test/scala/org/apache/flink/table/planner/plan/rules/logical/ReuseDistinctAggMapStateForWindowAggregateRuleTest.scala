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

package org.apache.flink.table.planner.plan.rules.logical

import org.apache.flink.api.scala._
import org.apache.flink.table.api.config.OptimizerConfigOptions
import org.apache.flink.table.api.scala._
import org.apache.flink.table.planner.plan.optimize.program.FlinkStreamProgram
import org.apache.flink.table.planner.utils.TableTestBase

import org.junit.{Before, Test}

/**
  * Test for [[ReuseDistinctAggMapStateForWindowAggregateRule]] and
  * [[ReuseDistinctAggMapStateForDecomposedWindowAggregateRule]].
  */
class ReuseDistinctAggMapStateForWindowAggregateRuleTest extends TableTestBase {
  private val util = streamTestUtil()
  util.addDataStream[(Int, Double, Float, String, String)](
    "MyTable", 'int, 'double, 'float, 'string, 'name, 'proctime.proctime, 'rowtime.rowtime)
  util.buildStreamProgram(FlinkStreamProgram.PHYSICAL)

  @Before
  def before(): Unit = {
    util.tableEnv.getConfig.getConfiguration.setBoolean(
      OptimizerConfigOptions.TABLE_OPTIMIZER_REUSE_DISTINCT_AGG_MAP_STATE_ENABLED, true)
  }

  @Test
  def testNotMatchForNoGroupKey(): Unit = {
    val sql =
      """
        |SELECT
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND),
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testNotMatchForNoEnumerableGroupKey(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND),
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |GROUP BY `string`,
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testNotMatchForNoDistinctAggCall(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND),
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(`float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY `string`,
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testNotMatchForSessionWindow(): Unit = {
    val sql =
      s"""
         |SELECT
         |  `string`,
         |  SESSION_START(rowtime, INTERVAL '0.005' SECOND),
         |  SESSION_END(rowtime, INTERVAL '0.005' SECOND),
         |  COUNT(DISTINCT `float`)
         |FROM MyTable
         |WHERE `string` IN (
         |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
         |GROUP BY `string`,
         |  SESSION(rowtime, INTERVAL '0.005' SECOND)
         |""".stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testSingleGroupKey(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND),
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY `string`,
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testGroupKeyWithNullValue(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testSingleEnumerableGroupKeyWithOrCondition(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND),
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` = 'Hi' OR `string` = 'Hello' OR `string` = 'Hallo'
        |GROUP BY `string`,
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testSingleEnumerableGroupKeyWithOtherFilter(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND),
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |  AND NOT `name` = 'a'
        |GROUP BY `string`,
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testMultipleDistinctAggCall(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testMultipleGroupKey(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testAggWithFilter(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testNotMatchForGroupingSetsWithoutEnumerableKeys(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |GROUP BY GROUPING SETS ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testNotMatchForGroupingSetsWithoutEnumerableKeysAndUnRelatedFilter(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `int` IN (1, 2, 3)
        |GROUP BY GROUPING SETS ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testGroupingSets(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testGroupingSetWithMultipleDistinctAggCall(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testGroupingSetWithAggCallWithFilterClause(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testGroupingSetWithMultipleGroupKey(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testGroupingSetsWithGroupId(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testNotMatchForCubeWithoutEnumerableKeys(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |GROUP BY CUBE ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testNotMatchForCubeWithoutEnumerableKeysAndUnRelatedFilter(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `int` IN (1, 2, 3)
        |GROUP BY CUBE ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testCube(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testCubeWithMultipleDistinctAggCall(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testCubeWithAggCallWithFilterClause(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testCubeWithMultipleGroupKey(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testCubeWithGroupId(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testNotMatchForRollupWithoutEnumerableKeys(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |GROUP BY ROLLUP ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testNotMatchForRollupWithoutEnumerableKeysAndUnRelatedFilter(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  `name`,
        |  TUMBLE_START(rowtime, INTERVAL '0.005' SECOND) as w_start,
        |  TUMBLE_END(rowtime, INTERVAL '0.005' SECOND),
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `int` IN (1, 2, 3)
        |GROUP BY ROLLUP ((`string`), (`name`)),
        |  TUMBLE(rowtime, INTERVAL '0.005' SECOND)
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testRollup(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testRollupWithMultipleDistinctAggCall(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testRollupWithAggCallWithFilterClause(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testRollupWithMultipleGroupKey(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testRollupWithGroupId(): Unit = {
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
    util.verifyPlan(sql)
  }
}
