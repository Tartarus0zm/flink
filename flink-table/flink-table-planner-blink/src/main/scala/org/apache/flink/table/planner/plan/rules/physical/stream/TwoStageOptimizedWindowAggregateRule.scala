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

package org.apache.flink.table.planner.plan.rules.physical.stream

import org.apache.flink.table.api.config.ExecutionConfigOptions
import org.apache.flink.table.planner.calcite.{FlinkContext, FlinkTypeFactory}
import org.apache.flink.table.planner.plan.`trait`.{AccMode, AccModeTrait, FlinkRelDistribution, FlinkRelDistributionTraitDef}
import org.apache.flink.table.planner.plan.logical.TumblingGroupWindow
import org.apache.flink.table.planner.plan.metadata.FlinkRelMetadataQuery
import org.apache.flink.table.planner.plan.nodes.FlinkConventions
import org.apache.flink.table.planner.plan.nodes.physical.stream.{StreamExecExchange, StreamExecGlobalGroupWindowAggregate, StreamExecGroupWindowAggregate, StreamExecLocalGroupWindowAggregate}
import org.apache.flink.table.planner.plan.rules.physical.FlinkExpandConversionRule.satisfyDistribution
import org.apache.flink.table.planner.plan.utils.AggregateUtil.{isRowtimeAttribute, timeFieldIndex}
import org.apache.flink.table.planner.plan.utils.{AggregateInfoList, AggregateUtil, WindowEmitStrategy}
import org.apache.flink.table.planner.utils.AggregatePhaseStrategy
import org.apache.flink.table.planner.utils.TableConfigUtils.getWindowAggPhaseStrategy

import org.apache.calcite.plan.RelOptRule.{any, operand}
import org.apache.calcite.plan.{RelOptRule, RelOptRuleCall}
import org.apache.calcite.rel.RelNode

import java.util

import scala.collection.JavaConversions._

/**
  * Rule that matches [[StreamExecGroupWindowAggregate]] on [[StreamExecExchange]]
  * with the following condition:
  * 1. mini-batch is enabled in given TableConfig,
  * 2. two-phase aggregation is enabled in given TableConfig,
  * 3. all aggregate functions are mergeable,
  * 4. the input of exchange does not satisfy the shuffle distribution,
  * 5. only support event-time tumble window,
  * 6. not allow lateness,
  * 7. not support early-fire and later-fire,
  * 8. not support Table Aggregate.
  *
  * and converts them to
  * {{{
  *   StreamExecGlobalGroupWindowAggregate
  *   +- StreamExecExchange
  *      +- StreamExecLocalGroupWindowAggregate
  *         +- input of exchange
  * }}}
  */
class TwoStageOptimizedWindowAggregateRule extends RelOptRule(
  operand(classOf[StreamExecGroupWindowAggregate],
    operand(classOf[StreamExecExchange],
      operand(classOf[RelNode], any))),
    "TwoStageOptimizedWindowAggregateRule") {

  override def matches(call: RelOptRuleCall): Boolean = {
    val tableConfig = call.getPlanner.getContext.unwrap(classOf[FlinkContext]).getTableConfig
    val agg: StreamExecGroupWindowAggregate = call.rel(0)
    val realInput: RelNode = call.rel(2)

    val needRetraction = StreamExecRetractionRules.isAccRetract(realInput)
    val fmq = FlinkRelMetadataQuery.reuseOrCreate(call.getMetadataQuery)
    val monotonicity = fmq.getRelModifiedMonotonicity(agg)
    val needRetractionArray = AggregateUtil.getNeedRetractions(
      agg.getGrouping.length, needRetraction, monotonicity, agg.aggCalls)

    val aggInfoList = AggregateUtil.transformToStreamAggregateInfoList(
      agg.aggCalls,
      agg.getInput.getRowType,
      needRetractionArray,
      needRetraction,
      isStateBackendDataViews = true)

    val isMiniBatchEnabled = tableConfig.getConfiguration.getBoolean(
      ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_WINDOW_AGG_ENABLED)
    val isTwoPhaseEnabled =
      getWindowAggPhaseStrategy(tableConfig) == AggregatePhaseStrategy.TWO_PHASE
    val emitStrategy = WindowEmitStrategy(tableConfig, agg.window)
    val isTableAggregate =
      AggregateUtil.isTableAggregate(aggInfoList.getActualAggregateCalls.toList)

    isMiniBatchEnabled && isTwoPhaseEnabled && isRowtimeAttribute(agg.window.timeAttribute) &&
      AggregateUtil.doAllSupportPartialMerge(aggInfoList.aggInfos) &&
      !isInputSatisfyRequiredDistribution(realInput, agg.getGrouping) &&
      agg.window.isInstanceOf[TumblingGroupWindow] && !emitStrategy.produceUpdates &&
      !isTableAggregate
  }

  private def isInputSatisfyRequiredDistribution(input: RelNode, keys: Array[Int]): Boolean = {
    val requiredDistribution = createDistribution(keys)
    val inputDistribution = input.getTraitSet.getTrait(FlinkRelDistributionTraitDef.INSTANCE)
    inputDistribution.satisfies(requiredDistribution)
  }

  override def onMatch(call: RelOptRuleCall): Unit = {
    val agg: StreamExecGroupWindowAggregate = call.rel(0)
    val realInput: RelNode = call.rel(2)
    val needRetraction = StreamExecRetractionRules.isAccRetract(realInput)
    val fmq = FlinkRelMetadataQuery.reuseOrCreate(call.getMetadataQuery)
    val monotonicity = fmq.getRelModifiedMonotonicity(agg)
    val needRetractionArray = AggregateUtil.getNeedRetractions(
      agg.getGrouping.length, needRetraction, monotonicity, agg.aggCalls)

    val localAggInfoList = AggregateUtil.transformToStreamAggregateInfoList(
      agg.aggCalls,
      realInput.getRowType,
      needRetractionArray,
      needRetraction,
      isStateBackendDataViews = false)

    val globalAggInfoList = AggregateUtil.transformToStreamAggregateInfoList(
      agg.aggCalls,
      realInput.getRowType,
      needRetractionArray,
      needRetraction,
      isStateBackendDataViews = true)

    val globalHashAgg = createTwoStageAgg(realInput, localAggInfoList, globalAggInfoList, agg)
    call.transformTo(globalHashAgg)
  }

  // the difference between localAggInfos and aggInfos is local agg use heap dataview,
  // but global agg use state dataview
  private def createTwoStageAgg(
      input: RelNode,
      localAggInfoList: AggregateInfoList,
      globalAggInfoList: AggregateInfoList,
      agg: StreamExecGroupWindowAggregate): StreamExecGlobalGroupWindowAggregate = {
    val inputTimestampIndex = timeFieldIndex(input.getRowType,
      relBuilderFactory.create(input.getCluster, null), agg.window.timeAttribute)

    val localAggRowType = AggregateUtil.inferLocalAggRowType(
      localAggInfoList,
      input.getRowType,
      agg.getGrouping,
      input.getCluster.getTypeFactory.asInstanceOf[FlinkTypeFactory])

    val config = input.getCluster.getPlanner.getContext.unwrap(classOf[FlinkContext]).getTableConfig
    val emitStrategy = WindowEmitStrategy(config, agg.window)
    // local agg shouldn't produce AccRetract Message
    val localAggTraitSet = input.getTraitSet.plus(AccModeTrait(AccMode.Acc))
    val localHashAgg = new StreamExecLocalGroupWindowAggregate(
      agg.getCluster,
      localAggTraitSet,
      input,
      localAggRowType, // local window output rowType
      input.getRowType,
      agg.getGrouping,
      agg.aggCalls,
      agg.window.asInstanceOf[TumblingGroupWindow],
      agg.getWindowProperties,
      inputTimestampIndex,
      localAggInfoList,
      globalAggInfoList)

    // grouping keys is forwarded by local agg, use indices instead of groupings
    val globalGrouping = agg.getGrouping.indices.toArray
    val globalDistribution = createDistribution(globalGrouping)
    // create exchange if needed
    val newGlobalInput = satisfyDistribution(
      FlinkConventions.STREAM_PHYSICAL, localHashAgg, globalDistribution)
    val globalAggProvidedTraitSet = agg.getTraitSet

    new StreamExecGlobalGroupWindowAggregate(
      agg.getCluster,
      globalAggProvidedTraitSet,
      newGlobalInput,
      agg.getRowType,
      input.getRowType,
      globalGrouping,
      agg.aggCalls,
      agg.window.asInstanceOf[TumblingGroupWindow],
      agg.getWindowProperties,
      inputTimestampIndex,
      localAggInfoList,
      globalAggInfoList)
  }

  private def createDistribution(keys: Array[Int]): FlinkRelDistribution = {
    if (keys.nonEmpty) {
      val fields = new util.ArrayList[Integer]()
      keys.foreach(fields.add(_))
      FlinkRelDistribution.hash(fields)
    } else {
      FlinkRelDistribution.SINGLETON
    }
  }
}

object TwoStageOptimizedWindowAggregateRule {
  val INSTANCE: RelOptRule = new TwoStageOptimizedWindowAggregateRule
}


