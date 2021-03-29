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

import java.util
import java.lang.{Boolean => JBool}

import scala.collection.Seq
import scala.collection.JavaConversions._

import org.junit.runner.RunWith
import org.junit.runners.Parameterized
import org.junit.{Before, Test}

/**
  * Test for [[ReuseDistinctAggMapStateForAggregateRule]] and
  * [[ReuseDistinctAggMapStateForDecomposedAggregateRule]].
  */
@RunWith(classOf[Parameterized])
class ReuseDistinctAggMapStateForAggregateRuleTest(enablePartialFinal: JBool)
  extends TableTestBase {

  private val util = streamTestUtil()
  util.addTableSource[(Int, Double, Float, String, String)](
    "MyTable", 'int, 'double, 'float, 'string, 'name)
  util.buildStreamProgram(FlinkStreamProgram.PHYSICAL)

  @Before
  def before(): Unit = {
    if (enablePartialFinal) {
      util.tableEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_DISTINCT_AGG_SPLIT_ENABLED, true)
    }
    util.tableEnv.getConfig.getConfiguration.setBoolean(
      OptimizerConfigOptions.TABLE_OPTIMIZER_REUSE_DISTINCT_AGG_MAP_STATE_ENABLED, true)
  }

  @Test
  def testNotMatchForNoGroupKey(): Unit = {
    util.verifyPlan("SELECT COUNT(DISTINCT `float`) FROM MyTable")
  }

  @Test
  def testNotMatchForNoEnumerableGroupKey(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |GROUP BY `string`
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testNotMatchForNoDistinctAggCall(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  COUNT(`float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY `string`
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testSingleGroupKey(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY `string`
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testGroupKeyWithNullValue(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testSingleEnumerableGroupKeyWithOrCondition(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` = 'Hi' OR `string` = 'Hello' OR `string` = 'Hallo'
        |GROUP BY `string`
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testSingleEnumerableGroupKeyWithOtherFilter(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |  AND NOT `name` = 'a'
        |GROUP BY `string`
      """.stripMargin
    util.verifyPlan(sql)
  }

  @Test
  def testMultipleDistinctAggCall(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testMultipleGroupKey(): Unit = {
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
    util.verifyPlan(sql)
  }

  @Test
  def testAggWithFilter(): Unit = {
    val sql =
      """
        |SELECT
        |  `string`,
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY `string`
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |GROUP BY GROUPING SETS ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `int` IN (1, 2, 3)
        |GROUP BY GROUPING SETS ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`),
        |  COUNT(DISTINCT `int`),
        |  CAST(AVG(`int`) AS INT)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`),(`name`))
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
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') AND
        |  `name` IN ('a', 'b', 'c')
        |GROUP BY GROUPING SETS ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY GROUPING SETS ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |GROUP BY CUBE ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `int` IN (1, 2, 3)
        |GROUP BY CUBE ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`),
        |  COUNT(DISTINCT `int`),
        |  CAST(AVG(`int`) AS INT)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`),(`name`))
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
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') AND
        |  `name` IN ('a', 'b', 'c')
        |GROUP BY CUBE ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY CUBE ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |GROUP BY ROLLUP ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `int` IN (1, 2, 3)
        |GROUP BY ROLLUP ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`),
        |  COUNT(DISTINCT `int`),
        |  CAST(AVG(`int`) AS INT)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`),(`name`))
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
        |  COUNT(DISTINCT `float`) filter (where not MOD(`int`, 2) = 1)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you') AND
        |  `name` IN ('a', 'b', 'c')
        |GROUP BY ROLLUP ((`string`), (`name`))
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
        |  COUNT(DISTINCT `float`)
        |FROM MyTable
        |WHERE `string` IN (
        |  'Hi', 'Hello', 'Hello world', 'Hallo', 'Nice to meet you')
        |GROUP BY ROLLUP ((`string`), (`name`))
      """.stripMargin
    util.verifyPlan(sql)
  }
}

object ReuseDistinctAggMapStateForAggregateRuleTest {

  @Parameterized.Parameters(name = "PartialAgg={0}")
  def parameters(): util.Collection[Array[java.lang.Object]] = {

    Seq[Array[AnyRef]](
      Array(JBool.TRUE),
      Array(JBool.FALSE)
    )
  }
}
