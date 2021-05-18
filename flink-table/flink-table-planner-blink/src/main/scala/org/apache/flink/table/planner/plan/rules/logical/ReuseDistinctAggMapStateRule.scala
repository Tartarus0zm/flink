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

import org.apache.flink.table.api.config.OptimizerConfigOptions
import org.apache.flink.table.planner.calcite.{FlinkContext, FlinkLogicalRelFactories, FlinkRelBuilder}
import org.apache.flink.table.planner.plan.logical.{CumulatingGroupWindow, InfiniteCumulatingGroupWindow, SlidingGroupWindow, TumblingGroupWindow}
import org.apache.flink.table.planner.plan.nodes.logical.{FlinkLogicalAggregate, FlinkLogicalCalc, FlinkLogicalExpand, FlinkLogicalWindowAggregate}
import org.apache.flink.table.planner.plan.rules.logical.ReuseDistinctAggMapStateRule.{castRexInputRef, extractEnumerableVal, parseProjectsAndFilter}
import org.apache.flink.table.planner.plan.utils.FlinkRelOptUtil

import org.apache.calcite.plan.RelOptRule.{any, operand}
import org.apache.calcite.plan.{RelOptRule, RelOptRuleCall, RelOptRuleOperand}
import org.apache.calcite.rel.core.Aggregate.Group
import org.apache.calcite.rel.core.{Aggregate, AggregateCall}
import org.apache.calcite.rel.RelNode
import org.apache.calcite.rel.`type`.{RelDataType, RelDataTypeFactory}
import org.apache.calcite.rex.{RexBuilder, RexCall, RexInputRef, RexLiteral, RexNode, RexUtil}
import org.apache.calcite.sql.fun.SqlStdOperatorTable
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.util.ImmutableBitSet

import java.util

import scala.collection.JavaConversions._
import scala.collection.mutable

/**
 * Utility to create equivalent RelNode tree.
 *
 * @tparam T
 */
trait EquivalentBuilder[T <: Aggregate] {

  /**
   * Whether aggregate could apply reuse map state.
   * @param oldAgg
   */
  def matchesReuseDistinctMapState(oldAgg: T): Boolean

  /**
   * Builds a new aggregate RelNode and push it into RelBuilder.
   *
   * @param relBuilder
   * @param oldAgg         old aggregate
   * @param aggregateCalls aggregate calls for new aggregate
   * @param groupSet       group sets for new aggregate
   */
  def addNewAggregate(
      relBuilder: FlinkRelBuilder,
      oldAgg: T,
      aggregateCalls: Seq[AggregateCall],
      groupSet: ImmutableBitSet): Unit

  /**
   * Builds a new expand RelNode and push it into RelBuilder.
   *
   * @param relBuilder
   * @param oldAgg          old aggregate
   * @param outputRowType   new output RowType for new expand RelNode
   * @param projects        projects for new expand
   * @param expandIdIndices expandId indices for new expand
   */
  def addNewExpand(
      relBuilder: FlinkRelBuilder,
      oldAgg: T,
      outputRowType: RelDataType,
      projects: util.List[util.List[RexNode]],
      expandIdIndices: Int*): Unit
}

/**
 * Utility to analyze group key.
 */
trait GroupKeyAnalyzer {

  /**
   * Whether matched aggregate contains enumerable groupKeys.
   *
   * @param call
   * @return true if matched aggregate contains enumerable groupKeys, else false.
   */
  def containEnumerableGroupKeys(call: RelOptRuleCall): Boolean

  /**
   * Analyzes groupKeys of matched aggregate .
   *
   * @param call
   * @return a tuple contains 3 arrays.
   *         The first array are not enumerable group keys.
   *         The second array are enumerable group keys.
   *         The third array are values of enumerable group keys.
   */
  def analyzeGroupKeys(
      call: RelOptRuleCall): (Array[Int], Array[Int], Array[Seq[Any]])
}

/**
 * This rule rewrites an aggregation query with distinct aggregate on enumerable group keys
 * into an equivalent aggregation with expand to reuse distinct mapState.
 *
 * Examples:
 *
 * MyTable: a: BIGINT, b: INT, c: VARCHAR(32)
 *
 * Original records:
 * +-----+-----+-----+
 * |  a  |  b  |  c  |
 * +-----+-----+-----+
 * |  1  |  1  |  c1 |
 * +-----+-----+-----+
 * |  1  |  2  |  c2 |
 * +-----+-----+-----+
 * |  2  |  1  |  c1 |
 * +-----+-----+-----+
 * SQL:
 * SELECT a, COUNT(DISTINCT b) FROM MyTable WHERE a in (1,2,3) GROUP BY c, a
 *
 * Logical plan:
 * {{{
 *   LogicalCalc(select=[a, EXPR$1])
 * +- LogicalAggregate(group=[{0, 1}], EXPR$1=[COUNT(DISTINCT $2)])
 *    +- LogicalCalc(select=[c, a, b], where=[OR(=(a, 1:BIGINT), =(a, 2:BIGINT), =(a, 3:BIGINT))])
 *       +- LogicalTableSourceScan(table=[[builtin, default, MyTable]])
 * }}}
 *
 * Logical plan after this rule applied:
 * {{{
 *   LogicalCalc(select=[a, uv], where=[<>(cnt, 0)])
 * +- LogicalExpand(projects=[
 *      {c=[$0], CAST(1:BIGINT):BIGINT, uv=[$1], cnt=[$2]},
 *      {c=[$0], CAST(2:BIGINT):BIGINT, uv=[$3], cnt=[$4]},
 *      {c=[$0], CAST(3:BIGINT):BIGINT, uv=[$5], cnt=[$6]}])
 *    +- LogicalAggregate(group=[{0}],
 *         t1=[COUNT(DISTINCT $2) FILTER $3], t2=[COUNT() FILTER $3],
 *         t3=[COUNT(DISTINCT $2) FILTER $4], t4=[COUNT() FILTER $4],
 *         t5=[COUNT(DISTINCT $2) FILTER $5], t6=[COUNT() FILTER $5])
 *       +- LogicalCalc(select=[c, a, b, =(CAST(a), 1) AS $f3, =(CAST(a), 2) AS $f4,
 *            =(CAST(a), 3) AS $f5], where=[OR(=(a, 1:BIGINT), =(a, 2:BIGINT), =(a, 3:BIGINT))])
 *          +- LogicalTableSourceScan(table=[[builtin, default, MyTable]])
 * }}}
 */
abstract class ReuseDistinctAggMapStateRule[T <: Aggregate](
    equivalentBuilder: EquivalentBuilder[T],
    groupKeyAnalyzer: GroupKeyAnalyzer,
    operand: RelOptRuleOperand,
    description: String)
  extends RelOptRule(
    operand,
    FlinkLogicalRelFactories.FLINK_LOGICAL_REL_BUILDER,
    description) {

  override def matches(call: RelOptRuleCall): Boolean = {
    val tableConfig = call.getPlanner.getContext.unwrap(classOf[FlinkContext]).getTableConfig
    val agg: T = call.rel(0)

    tableConfig.getConfiguration.getBoolean(
      OptimizerConfigOptions.TABLE_OPTIMIZER_REUSE_DISTINCT_AGG_MAP_STATE_ENABLED) &&
      equivalentBuilder.matchesReuseDistinctMapState(agg) &&
      groupKeyAnalyzer.containEnumerableGroupKeys(call)
  }

  override def onMatch(call: RelOptRuleCall): Unit = {
    val agg: T = call.rel(0)
    val rexBuilder = call.builder().getRexBuilder
    val groupKeys = agg.getGroupSet.toList
    val groupCount = agg.getGroupCount
    val aggCalls = agg.getAggCallList
    val (remainGroupKeys, enumGroupKeys, enumValues) = groupKeyAnalyzer.analyzeGroupKeys(call)
    val relBuilder = call.builder().asInstanceOf[FlinkRelBuilder]
    val aggInput: RelNode = call.rel(1)
    relBuilder.push(aggInput)

    // add extra count agg call to exclude non-exists group key value
    val extraCountAggCall = AggregateCall.create(
      SqlStdOperatorTable.COUNT,
      false,
      false,
      new util.ArrayList[Integer](),
      -1,
      groupCount,
      relBuilder.peek(),
      null,
      null)
    val allAggCalls = new util.ArrayList[AggregateCall](aggCalls)
    allAggCalls.add(extraCountAggCall)
    val composedGroupKeys = composeMultipleSet(enumValues)
    val newAggCalls = new util.ArrayList[AggregateCall]()
    val nodes = new util.ArrayList[RexNode](relBuilder.fields)
    val expandProjects = new util.ArrayList[util.List[RexNode]]()
    val filterPredFieldsOffset: Int = nodes.size
    var x: Int = 0
    val filterMappings = new util.LinkedHashMap[(Integer, Integer), Integer]
    val aggOutputFields = agg.getRowType.getFieldList
    composedGroupKeys.zipWithIndex.foreach { case (composedGroupKey, filterIdx) =>
      val expandProject = new util.ArrayList[RexNode]()
      // generate expand projects mapping to the original aggregate group keys
      groupKeys.zipWithIndex.foreach { case (groupKey, groupKeyIdx) =>
        val fieldType = aggOutputFields.get(groupKeyIdx).getType
        val idxInRemainGroupKeys = remainGroupKeys.indexOf(groupKey)
        val expr = if (idxInRemainGroupKeys >= 0) {
          rexBuilder.makeInputRef(fieldType, idxInRemainGroupKeys)
        } else {
          val idxInEnumerableGroupKeys = enumGroupKeys.indexOf(groupKey)
          val valueIdx = composedGroupKey(idxInEnumerableGroupKeys)
          val values = enumValues(idxInEnumerableGroupKeys)
          val currentValue = values(valueIdx)
          rexBuilder.makeLiteral(currentValue, fieldType, false)
        }
        expandProject.add(expr)
      }

      // generate filter predicates for aggCall
      val newAddFilterPreds = composedGroupKey.zipWithIndex.map {
        case (valueIdx, enumGroupKeysIdx) =>
          // enumGroupKeysIdx is the Nth enum group key
          // valueIdx is value position in Nth enum values
          val literalValue = enumValues(enumGroupKeysIdx)(valueIdx)
          val inputRefIdx = enumGroupKeys(enumGroupKeysIdx)
          val inputRef = relBuilder.field(inputRefIdx)
          if (literalValue != null) {
            val notNullableInputRef = rexBuilder.makeNotNull(inputRef)
            relBuilder.equals(notNullableInputRef, relBuilder.literal(literalValue))
          } else {
            relBuilder.isNull(inputRef)
          }
      }

      // generate expand projects mapping to the original aggregate call
      val newAddFilterPred = relBuilder.and(newAddFilterPreds: _*)
      val newAggCallFieldOffSet = remainGroupKeys.length + filterIdx * allAggCalls.size
      allAggCalls.zipWithIndex.foreach { case (aggCall, aggCallIdx) =>
        val oldFilterArg = aggCall.filterArg
        if (!filterMappings.contains(oldFilterArg, filterIdx)) {
          val filterPred = if (oldFilterArg >= 0) {
            relBuilder.and(newAddFilterPred, relBuilder.field(oldFilterArg))
          } else {
            newAddFilterPred
          }
          nodes.add(filterPred)
          // newFilterArg is index of the new agg filter expression on input node
          val newFilterArg = filterPredFieldsOffset + x
          filterMappings.put((oldFilterArg, filterIdx), newFilterArg)
          x += 1
        }

        val newFilterArg = filterMappings(oldFilterArg, filterIdx)
        // adapt original aggregate call
        val newAggCall = aggCall.adaptTo(
          relBuilder.peek(),
          aggCall.getArgList,
          newFilterArg,
          groupCount,
          remainGroupKeys.length)
        newAggCalls.add(newAggCall)
        expandProject.add(
          rexBuilder.makeInputRef(aggCall.`type`, newAggCallFieldOffSet + aggCallIdx))
      }
      expandProjects.add(expandProject)
    }

    // creates new calc to add filter agg conditions, push it into relBuilder
    relBuilder.project(nodes)

    // creates new aggregate, push it into relBuilder
    equivalentBuilder.addNewAggregate(
      relBuilder,
      agg,
      newAggCalls,
      ImmutableBitSet.of(remainGroupKeys: _*))

    // creates new expand, push it into relBuilder
    val countAggCallFieldIdxInExpand = groupCount + aggCalls.length
    val countAggCallFieldType = extraCountAggCall.`type`
    val expandIdIndices = enumGroupKeys.map(groupKeys.indexOf)
    val expandRowType = buildExpandRowType(
      agg.getCluster.getTypeFactory,
      agg.getRowType,
      countAggCallFieldIdxInExpand,
      countAggCallFieldType)
    equivalentBuilder.addNewExpand(
      relBuilder,
      agg,
      expandRowType,
      expandProjects,
      expandIdIndices: _*)

    val topProjects = new util.ArrayList[RexNode](relBuilder.fields)
    // add projects to remove count(*) aggregate call
    val countAggCallExpr = topProjects.remove(countAggCallFieldIdxInExpand)
    // add condition to filter out cnt != 0 from input records
    val countAggCallPred = relBuilder.notEquals(countAggCallExpr, relBuilder.literal(0L))
    relBuilder.filter(countAggCallPred).project(topProjects)

    val newRel = relBuilder.build()
    call.transformTo(newRel)
  }

  /**
   * Composes multiple set. e.g there are three enumerable group keys: X/Y/Z,
   * X has 4 values (x0/x1/x2/x3), Y has 2 values (y0/y1), z has 3 values (z0/z1/z2).
   * There are 24 (24=4*2*3) ways to compose XYZ:
   * (x0y0z0, x1y0z0, x2y0z0, x3y0z0, x0y1z0, x1y1z0, x2y1z0, x3y1z0,
   * x0y0z1, x1y0z1, x2y0z1, x3y0z1, x0y1z1, x1y1z1, x2y1z1, x3y1z1,
   * x0y0z2, x1y0z2, x2y0z2, x3y0z2, x0y1z2, x1y1z2, x2y1z2, x3y1z2)
   *
   * @param inputs given sequences
   * @return all possible composed sets. Each composed set is an int array which length is
   *         group keys size. The Nth value in the array is the position of value in the Nth
   *         group key.
   */
  private def composeMultipleSet(inputs: Iterable[Seq[Any]]): Iterable[Array[Int]] = {
    val lengthOfInputs = inputs.map(_.length)
    val totalPossibleNum = lengthOfInputs.product
    (0 until totalPossibleNum).map { idx =>
      var next = idx
      val currentComposed = new mutable.ArrayBuffer[Int]()
      lengthOfInputs.foreach { length =>
        currentComposed += next % length
        next = next / length
      }
      currentComposed.toArray[Int]
    }
  }

  private def buildExpandRowType(
      typeFactory: RelDataTypeFactory,
      inputType: RelDataType,
      countAggCallFieldIdxInExpand: Int,
      countAggCallFieldType: RelDataType): RelDataType = {
    val allFieldTypeList = inputType.getFieldList.map(_.getType)
    val allFieldNames = inputType.getFieldNames

    val typeList = new mutable.ArrayBuffer[RelDataType]()
    val fieldNameList = new mutable.ArrayBuffer[String]()

    typeList ++= allFieldTypeList.take(countAggCallFieldIdxInExpand)
    fieldNameList ++= allFieldNames.take(countAggCallFieldIdxInExpand)

    typeList += countAggCallFieldType

    fieldNameList += buildUniqueFieldName(allFieldNames, "$cnt")

    typeList ++= allFieldTypeList.drop(countAggCallFieldIdxInExpand)
    fieldNameList ++= allFieldNames.drop(countAggCallFieldIdxInExpand)
    typeFactory.createStructType(typeList, fieldNameList)
  }

  /**
   * Get unique field name based on existed `allFieldNames` collection.
   * NOTES: the new unique field name will be added to existed `allFieldNames` collection.
   */
  private def buildUniqueFieldName(
      allFieldNames: Seq[String],
      toAddFieldName: String): String = {
    var name = toAddFieldName
    var i = 0
    val allFieldNamesSet = mutable.Set[String](allFieldNames: _*)
    while (allFieldNamesSet.contains(name)) {
      name = toAddFieldName + "_" + i
      i += 1
    }
    allFieldNamesSet.add(name)
    name
  }
}

/**
 * Utility to analyze group key for simple aggregate.
 */
object GroupKeyAnalyzerForSimpleAggregate extends GroupKeyAnalyzer {

  override def containEnumerableGroupKeys(
      call: RelOptRuleCall): Boolean = {
    val calc: FlinkLogicalCalc = call.rel(1)
    if (calc.getProgram.getCondition == null) {
      return false
    }
    val agg: Aggregate = call.rel(0)
    val rexBuilder = call.builder().getRexBuilder
    val (_, enumerableGroupKeys, _) = analyzeGroupKeys(agg.getGroupSet.toList, calc, rexBuilder)
    enumerableGroupKeys.nonEmpty
  }

  override def analyzeGroupKeys(
      call: RelOptRuleCall): (Array[Int], Array[Int], Array[Seq[Any]]) = {
    val calc: FlinkLogicalCalc = call.rel(1)
    val rexBuilder = call.builder().getRexBuilder
    val agg: Aggregate = call.rel(0)
    val groupKeys = agg.getGroupSet.toList
    analyzeGroupKeys(groupKeys, calc, rexBuilder)
  }

  private def analyzeGroupKeys(
      fields: util.List[Integer],
      calc: FlinkLogicalCalc,
      rexBuilder: RexBuilder): (Array[Int], Array[Int], Array[Seq[Any]]) = {
    val remainGroupKeys = new mutable.ArrayBuffer[Int]()
    val enumerableGroupKeys = new mutable.ArrayBuffer[Int]()
    val valuesOfEnumerableGroupKeys = new mutable.ArrayBuffer[Seq[Any]]()
    val (projects, condition) = parseProjectsAndFilter(calc)
    fields.foreach { groupKey =>
      val enumerableValues = extractEnumerableVal(groupKey, projects, condition, rexBuilder)
      enumerableValues match {
        case Some(values) =>
          enumerableGroupKeys += groupKey
          valuesOfEnumerableGroupKeys += values
        case _ =>
          remainGroupKeys += groupKey
      }
    }
    (
      remainGroupKeys.toArray,
      enumerableGroupKeys.toArray,
      valuesOfEnumerableGroupKeys.toArray
    )
  }
}

/**
 * Utility to analyze group key for decomposed aggregate.
 * After apply [[DecomposeGroupingSetsRule]], group setting/cube/rollup aggregate would be
 * translated into [[Aggregate]] on top of [[Expand]].
 *
 */
object GroupKeyAnalyzerForDecomposedAggregate extends GroupKeyAnalyzer {

  override def containEnumerableGroupKeys(
      call: RelOptRuleCall): Boolean = {
    val calc: FlinkLogicalCalc = call.rel(2)
    if (calc.getProgram.getCondition == null) {
      return false
    }
    val agg: Aggregate = call.rel(0)
    val expand: FlinkLogicalExpand = call.rel(1)
    val rexBuilder = call.builder().getRexBuilder
    val (_, enumerableGroupKeys, _) = analyzeGroupKeys(
      agg.getGroupSet.toList,
      expand,
      calc,
      rexBuilder)
    if (enumerableGroupKeys.isEmpty) {
      false
    } else {
      // Do not apply the rule if enumerableGroupKeys all are expandIds fields
      val expandIdIndices = expand.expandIdIndices
      val isEnumGroupKeysAllExpandId = enumerableGroupKeys.forall(expandIdIndices.contains)
      !isEnumGroupKeysAllExpandId
    }
  }

  override def analyzeGroupKeys(
      call: RelOptRuleCall): (Array[Int], Array[Int], Array[Seq[Any]]) = {
    val agg: Aggregate = call.rel(0)
    val groupKeys = agg.getGroupSet.toList
    val expand: FlinkLogicalExpand = call.rel(1)
    val calc: FlinkLogicalCalc = call.rel(2)
    val rexBuilder = call.builder().getRexBuilder
    analyzeGroupKeys(groupKeys, expand, calc, rexBuilder)
  }

  private def analyzeGroupKeys(
      groupKeys: util.List[Integer],
      expand: FlinkLogicalExpand,
      calc: FlinkLogicalCalc,
      rexBuilder: RexBuilder): (Array[Int], Array[Int], Array[Seq[Any]]) = {
    val remainGroupKeys = new mutable.ArrayBuffer[Int]()
    val enumerableGroupKeys = new mutable.ArrayBuffer[Int]()
    val valuesOfEnumerableGroupKeys = new mutable.ArrayBuffer[Seq[Any]]()
    val expandProjects = expand.projects
    val (calcProjects, calcCondition) = parseProjectsAndFilter(calc)
    groupKeys.foreach { groupKey =>
      val literalVals = new mutable.ArrayBuffer[Any]()
      val rexInputRefIndices = new mutable.ArrayBuffer[Int]()
      val expandLines = expandProjects.size()
      expandProjects.foreach { projects =>
        projects.get(groupKey) match {
          case literal: RexLiteral =>
            literalVals += FlinkRelOptUtil.getLiteralValue(literal)
          case rex =>
            val rexInputRef = castRexInputRef(rex)
            rexInputRef match {
              case Some(inputRef) => rexInputRefIndices += inputRef.getIndex
              case _ => // ignore
            }
        }
      }
      if (literalVals.size == expandLines) {
        // if mapping Expand projects of current group key are all literals, e.g $e,
        // it must be enumerable
        enumerableGroupKeys += groupKey
        valuesOfEnumerableGroupKeys += literalVals.toSet.toSeq
      } else if (literalVals.size + rexInputRefIndices.size == expandLines &&
        rexInputRefIndices.toSet.size == 1) {
        // if mapping Expand projects of current group key only contain literal
        // and RexInputRef, besides all RexInputRefs infer to same input field,
        // continue to derive enumerable value of inner calc.
        val fieldIdx = rexInputRefIndices.head
        val enumerableValues = extractEnumerableVal(
          fieldIdx, calcProjects, calcCondition, rexBuilder)
        enumerableValues match {
          case Some(values) =>
            enumerableGroupKeys += groupKey
            literalVals ++= values
            valuesOfEnumerableGroupKeys += literalVals.toSet.toSeq
          case _ =>
            remainGroupKeys += groupKey
        }
      } else {
        remainGroupKeys += groupKey
      }
    }
    (
      remainGroupKeys.toArray,
      enumerableGroupKeys.toArray,
      valuesOfEnumerableGroupKeys.toArray
    )
  }
}

/**
 * Utility to create equivalent RelNode tree for unbounded aggregate.
 */
object AggregateEquivalentBuilder extends EquivalentBuilder[FlinkLogicalAggregate] {

  override def matchesReuseDistinctMapState(
      oldAgg: FlinkLogicalAggregate): Boolean = {
    oldAgg.getGroupType == Group.SIMPLE && oldAgg.getAggCallList.exists(_.isDistinct)
  }

  override def addNewAggregate(
      relBuilder: FlinkRelBuilder,
      oldAgg: FlinkLogicalAggregate,
      aggregateCalls: Seq[AggregateCall],
      groupSet: ImmutableBitSet): Unit = {
    val groupKey = relBuilder.groupKey(groupSet)
    relBuilder.aggregate(groupKey, aggregateCalls)
  }

  override def addNewExpand(
      relBuilder: FlinkRelBuilder,
      oldAgg: FlinkLogicalAggregate,
      outputRowType: RelDataType,
      projects: util.List[util.List[RexNode]],
      expandIdIndices: Int*): Unit = {
    relBuilder.expand(outputRowType, projects, expandIdIndices: _*)
  }
}

class ReuseDistinctAggMapStateForAggregateRule
  extends ReuseDistinctAggMapStateRule[FlinkLogicalAggregate](
    AggregateEquivalentBuilder,
    GroupKeyAnalyzerForSimpleAggregate,
    operand(classOf[FlinkLogicalAggregate],
      operand(classOf[FlinkLogicalCalc], any)),
    "ReuseDistinctAggMapStateForAggregateRule")

class ReuseDistinctAggMapStateForDecomposedAggregateRule
  extends ReuseDistinctAggMapStateRule[FlinkLogicalAggregate](
    AggregateEquivalentBuilder,
    GroupKeyAnalyzerForDecomposedAggregate,
    operand(classOf[FlinkLogicalAggregate],
      operand(classOf[FlinkLogicalExpand],
        operand(classOf[FlinkLogicalCalc], any))),
    "ReuseDistinctAggMapStateForDecomposedAggregateRule")

/**
 * Utility to create equivalent RelNode tree for window aggregate.
 */
object WindowAggregateEquivalentBuilder extends EquivalentBuilder[FlinkLogicalWindowAggregate] {

  override def addNewAggregate(
      relBuilder: FlinkRelBuilder,
      oldAgg: FlinkLogicalWindowAggregate,
      aggregateCalls: Seq[AggregateCall],
      groupSet: ImmutableBitSet): Unit = {
    val newWindowAggregate = new FlinkLogicalWindowAggregate(
      oldAgg.getCluster,
      oldAgg.getTraitSet,
      relBuilder.peek(),
      groupSet,
      aggregateCalls,
      oldAgg.getWindow,
      oldAgg.getNamedProperties)
    relBuilder.push(newWindowAggregate)
  }

  override def addNewExpand(
      relBuilder: FlinkRelBuilder,
      oldAgg: FlinkLogicalWindowAggregate,
      outputRowType: RelDataType,
      projects: util.List[util.List[RexNode]],
      expandIdIndices: Int*): Unit = {
    val namedProperties = oldAgg.getNamedProperties
    val actualProjects: util.List[util.List[RexNode]] = if (namedProperties.nonEmpty) {
      val namedPropertiesCnt = namedProperties.size
      val namedPropertiesOffset = relBuilder.peek().getRowType.getFieldCount - namedPropertiesCnt
      val namedPropertiesProjects = (0 until namedPropertiesCnt).map { idx: Int =>
        relBuilder.field(namedPropertiesOffset + idx)
      }
      projects.map { oldProject =>
        val newProject = new util.ArrayList[RexNode](oldProject)
        newProject.addAll(namedPropertiesProjects)
        newProject
      }
    } else {
      projects
    }
    relBuilder.expand(outputRowType, actualProjects, expandIdIndices: _*)
  }

  override def matchesReuseDistinctMapState(
      oldAgg: FlinkLogicalWindowAggregate): Boolean = {
    // Reuse distinct map state could not apply session window because the window maybe changed
    // after remove some group keys
    val isFixedWindow = oldAgg.getWindow match {
      case _: TumblingGroupWindow |
           _: SlidingGroupWindow |
           _: CumulatingGroupWindow |
           _: InfiniteCumulatingGroupWindow => true
      case _ => false
    }
    oldAgg.getGroupType == Group.SIMPLE &&
      oldAgg.getAggCallList.exists(_.isDistinct) && isFixedWindow
  }
}

class ReuseDistinctAggMapStateForWindowAggregateRule
  extends ReuseDistinctAggMapStateRule[FlinkLogicalWindowAggregate](
    WindowAggregateEquivalentBuilder,
    GroupKeyAnalyzerForSimpleAggregate,
    operand(
      classOf[FlinkLogicalWindowAggregate],
      operand(classOf[FlinkLogicalCalc], any)),
    "ReuseDistinctAggMapStateForWindowAggregateRule")

class ReuseDistinctAggMapStateForDecomposedWindowAggregateRule
  extends ReuseDistinctAggMapStateRule[FlinkLogicalWindowAggregate](
    WindowAggregateEquivalentBuilder,
    GroupKeyAnalyzerForDecomposedAggregate,
    operand(classOf[FlinkLogicalWindowAggregate],
      operand(classOf[FlinkLogicalExpand],
        operand(classOf[FlinkLogicalCalc], any))),
    "ReuseDistinctAggMapStateForDecomposedWindowAggregateRule")

object ReuseDistinctAggMapStateRule {

  val AGGREGATE_INSTANCE = new ReuseDistinctAggMapStateForAggregateRule

  val WINDOW_AGGREGATE_INSTANCE = new ReuseDistinctAggMapStateForWindowAggregateRule

  val DECOMPOSED_AGGREGATE_INSTANCE = new ReuseDistinctAggMapStateForDecomposedAggregateRule

  val DECOMPOSED_WINDOW_AGGREGATE_INSTANCE = new
      ReuseDistinctAggMapStateForDecomposedWindowAggregateRule

  def parseProjectsAndFilter(
      calc: FlinkLogicalCalc): (util.List[RexNode], RexNode) = {
    val program = calc.getProgram
    val condition = program.expandLocalRef(program.getCondition)
    val projects = program.getProjectList.map(program.expandLocalRef)
    (projects, condition)
  }

  def castRexInputRef(rexCall: RexNode): Option[RexInputRef] = {
    rexCall match {
      case inputRef: RexInputRef => Some(inputRef)
      case rex: RexCall if rex.getKind == SqlKind.AS =>
        (rex.operands.head, rex.operands.last) match {
          case (inputRef: RexInputRef, _: RexLiteral) => Some(inputRef)
          case (_: RexLiteral, inputRef: RexInputRef) => Some(inputRef)
          case _ => None
        }
      case _ => None
    }
  }

  /**
   * Calculates the value set of the given input reference which is referred in predicate
   * expression.
   *
   * e.g for condition $1 IN ('a','b')
   * the value set of $1 is Some(('a','b'))
   *
   * for condition: $1 = 'a' OR $1 = 'b'
   * the value set of $1 is Some(('a','b'))
   *
   * for condition: $1 = 'a' OR $1 > 'b'
   * the value set of $1 is None
   *
   * for condition $1 < 'a' OR $1 > 'b'
   * the value set of $1 is None
   *
   * for condition $1 < 'a' AND $1 > 'b'
   * the value set of $1 is None
   *
   * for condition $1 = $2 OR $1 = 'b'
   * the value set of $1 is None
   *
   * @param fieldIdx   the index of the given column
   * @param condition  the predicate expression
   * @param rexBuilder RexBuilder instance to analyze the predicate expression
   * @return the value set of the given input reference
   */
  def extractEnumerableVal(
      fieldIdx: Int,
      projects: util.List[RexNode],
      condition: RexNode,
      rexBuilder: RexBuilder): Option[Seq[Any]] = {
    val fieldExpr = projects.get(fieldIdx)
    val rexInputRef = castRexInputRef(fieldExpr)
    rexInputRef match {
      case Some(inputRef) =>
        val isRelated = (r: RexNode) => r.accept(
          new FlinkRelOptUtil.ColumnRelatedVisitor(inputRef.getIndex))
        val (relatedSubRexNode, _) = FlinkRelOptUtil.partition(condition, rexBuilder, isRelated)
        relatedSubRexNode match {
          case Some(rexNode) =>
            val orParts = RexUtil.flattenOr(Vector(RexUtil.toDnf(rexBuilder, rexNode)))
            val values = orParts.map(valueOfSinglePredicate)
            if (values.contains(null)) {
              None
            } else {
              Some(values.flatten)
            }
          case _ => None
        }
      case _ => None
    }
  }

  private def valueOfSinglePredicate(condition: RexNode): Array[Any] = {
    if (condition == null) {
      return null
    }
    val convertedCondition = condition.asInstanceOf[RexCall]
    convertedCondition.getKind match {
      case SqlKind.EQUALS =>
        val (literalValue, op) = (
          convertedCondition.operands.head, convertedCondition.operands.last) match {
          case (_: RexInputRef, literal: RexLiteral) =>
            (FlinkRelOptUtil.getLiteralValue(literal), convertedCondition.getKind)
          case (rex: RexCall, literal: RexLiteral) if rex.getKind == SqlKind.AS =>
            (FlinkRelOptUtil.getLiteralValue(literal), convertedCondition.getKind)
          case (literal: RexLiteral, _: RexInputRef) =>
            (FlinkRelOptUtil.getLiteralValue(literal), convertedCondition.getKind.reverse())
          case (literal: RexLiteral, rex: RexCall) if rex.getKind == SqlKind.AS =>
            (FlinkRelOptUtil.getLiteralValue(literal), convertedCondition.getKind.reverse())
          case _ => (null, null)
        }
        if (op == null || literalValue == null) {
          null
        } else {
          Array(literalValue)
        }
      case SqlKind.IN =>
        val headRexInputRef = castRexInputRef(convertedCondition.operands.head)
        headRexInputRef match {
          case Some(_) =>
            val valuesOperands = convertedCondition.operands.drop(1)
            if (valuesOperands.forall(_.isA(SqlKind.LITERAL))) {
              valuesOperands.map { literal =>
                FlinkRelOptUtil.getLiteralValue(literal.asInstanceOf[RexLiteral])
              }.toArray
            } else {
              null
            }
          case _ => null
        }
      case SqlKind.IS_NULL => Array(null)
      case _ => null
    }
  }
}
