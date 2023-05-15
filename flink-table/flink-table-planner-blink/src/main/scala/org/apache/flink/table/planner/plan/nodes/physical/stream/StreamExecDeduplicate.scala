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

package org.apache.flink.table.planner.plan.nodes.physical.stream

import org.apache.flink.api.dag.Transformation
import org.apache.flink.streaming.api.operators.{KeyedProcessOperator, OneInputStreamOperator}
import org.apache.flink.streaming.api.transformations.OneInputTransformation
import org.apache.flink.table.api.{TableConfig, TableException}
import org.apache.flink.table.api.config.ExecutionConfigOptions
import org.apache.flink.table.dataformat.BaseRow
import org.apache.flink.table.planner.calcite.FlinkTypeFactory
import org.apache.flink.table.planner.delegation.StreamPlanner
import org.apache.flink.table.planner.plan.nodes.exec.{ExecNode, StreamExecNode}
import org.apache.flink.table.planner.plan.rules.physical.stream.StreamExecRetractionRules
import org.apache.flink.table.planner.plan.utils.KeySelectorUtil
import org.apache.flink.table.runtime.operators.bundle.KeyedMapBundleOperator
import org.apache.flink.table.runtime.operators.bundle.trigger.CountBundleTrigger
import org.apache.flink.table.runtime.operators.deduplicate.{
  ProcTimeDeduplicateKeepFirstRowFunction, ProcTimeDeduplicateKeepLastRowFunction,
  ProcTimeMiniBatchDeduplicateKeepFirstRowFunction,
  ProcTimeMiniBatchDeduplicateKeepLastRowFunction, RowTimeDeduplicateFunction,
  RowTimeMiniBatchDeduplicateFunction, RowTimeMiniBatchRetractOnceDeduplicateFunction}
import org.apache.flink.table.runtime.typeutils.{BaseRowSerializer, BaseRowTypeInfo}
import org.apache.flink.util.Preconditions
import org.apache.calcite.plan.{RelOptCluster, RelTraitSet}
import org.apache.calcite.rel.`type`.RelDataType
import org.apache.calcite.rel.{RelNode, RelWriter, SingleRel}
import java.util

import scala.collection.JavaConversions._

/**
  * Stream physical RelNode which deduplicate on keys and keeps only first row or last row.
  * This node is an optimization of [[StreamExecRank]] for some special cases.
  * Compared to [[StreamExecRank]], this node could use mini-batch and access less state.
  * <p>NOTES: only supports sort on proctime now, sort on rowtime will not translated into
  * StreamExecDeduplicate node.
  */
class StreamExecDeduplicate(
    cluster: RelOptCluster,
    traitSet: RelTraitSet,
    inputRel: RelNode,
    uniqueKeys: Array[Int],
    val isRowtime: Boolean,
    val keepLastRow: Boolean)
  extends SingleRel(cluster, traitSet, inputRel)
  with StreamPhysicalRel
  with StreamExecNode[BaseRow] {

  def getUniqueKeys: Array[Int] = uniqueKeys

  override def producesUpdates: Boolean = keepLastRow || isRowtime

  override def needsUpdatesAsRetraction(input: RelNode): Boolean = true

  override def consumesRetractions: Boolean = true

  override def producesRetractions: Boolean = false

  override def requireWatermark: Boolean = isRowtime

  override def deriveRowType(): RelDataType = getInput.getRowType

  override def copy(traitSet: RelTraitSet, inputs: util.List[RelNode]): RelNode = {
    new StreamExecDeduplicate(
      cluster,
      traitSet,
      inputs.get(0),
      uniqueKeys,
      isRowtime,
      keepLastRow)
  }

  override def explainTerms(pw: RelWriter): RelWriter = {
    val fieldNames = getRowType.getFieldNames
    val orderString = if (isRowtime) "ROWTIME" else "PROCTIME"
    val keep = if (keepLastRow) "LastRow" else "FirstRow"
    super.explainTerms(pw)
      .item("keep", keep)
      .item("key", uniqueKeys.map(fieldNames.get).mkString(", "))
      .item("order", orderString)
  }

  //~ ExecNode methods -----------------------------------------------------------

  override def getInputNodes: util.List[ExecNode[StreamPlanner, _]] = {
    List(getInput.asInstanceOf[ExecNode[StreamPlanner, _]])
  }

  override def replaceInputNode(
      ordinalInParent: Int,
      newInputNode: ExecNode[StreamPlanner, _]): Unit = {
    replaceInput(ordinalInParent, newInputNode.asInstanceOf[RelNode])
  }

  override protected def translateToPlanInternal(
      planner: StreamPlanner): Transformation[BaseRow] = {
    val inputIsAccRetract = StreamExecRetractionRules.isAccRetract(getInput)

    if (inputIsAccRetract) {
      throw new TableException("Deduplicate doesn't support retraction input stream currently.")
    }

    val inputTransform = getInputNodes.get(0).translateToPlan(planner)
      .asInstanceOf[Transformation[BaseRow]]

    val rowTypeInfo = inputTransform.getOutputType.asInstanceOf[BaseRowTypeInfo]
    val rowSerializer = rowTypeInfo.createSerializer(planner.getExecEnv.getConfig)
    val tableConfig = planner.getTableConfig

    val operator = if (isRowtime) {
      new RowtimeDeduplicateOperatorTranslator(rowTypeInfo, rowSerializer, tableConfig, this)
        .createDeduplicateOperator()
    } else {
      new ProcTimeDeduplicateOperatorTranslator(rowTypeInfo, rowSerializer, tableConfig, this)
        .createDeduplicateOperator()
    }

    val ret = new OneInputTransformation(
      inputTransform,
      getRelDetailedDescription,
      operator,
      rowTypeInfo,
      inputTransform.getParallelism)

    if (inputsContainSingleton()) {
      ret.setParallelism(1)
      ret.setMaxParallelism(1)
    }

    val selector = KeySelectorUtil.getBaseRowSelector(uniqueKeys, rowTypeInfo)
    ret.setStateKeySelector(selector)
    ret.setStateKeyType(selector.getProducedType)
    ret
  }
}

/**
 * Base translator to create deduplicate operator.
 */
abstract class DeduplicateOperatorTranslator(
    rowTypeInfo: BaseRowTypeInfo,
    serializer: BaseRowSerializer,
    tableConfig: TableConfig,
    deduplicate: StreamExecDeduplicate) {

  protected val generateRetraction = StreamExecRetractionRules.isAccRetract(deduplicate)
  protected val isMiniBatchDeduplicateEnabled = tableConfig.getConfiguration.getBoolean(
      ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_DEDUPLICATE_ENABLED)

  protected val minRetentionTime = tableConfig.getMinIdleStateRetentionTime

  protected val miniBatchSize = if (isMiniBatchDeduplicateEnabled) {
    val size = tableConfig.getConfiguration.getLong(
      ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_DEDUPLICATE_SIZE)
    Preconditions.checkArgument(size > 0,
      "Deduplicate mini-batch size must be greater than {}", "0")
    size
  } else {
    -1L
  }

  protected val keepLastRow = deduplicate.keepLastRow

  protected val isMiniBatchDeduplicateEmitUpdatePerRecordEnabled =
    tableConfig.getConfiguration.getBoolean(
      ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_DEDUPLICATE_EMIT_UPDATE_PER_RECORD_ENABLED)

  def createDeduplicateOperator(): OneInputStreamOperator[BaseRow, BaseRow]

}

/**
 * Translator to create process time deduplicate operator.
 */
class RowtimeDeduplicateOperatorTranslator(
    rowTypeInfo: BaseRowTypeInfo,
    serializer: BaseRowSerializer,
    tableConfig: TableConfig,
    deduplicate: StreamExecDeduplicate)
  extends DeduplicateOperatorTranslator(
    rowTypeInfo,
    serializer,
    tableConfig,
    deduplicate) {

  override def createDeduplicateOperator(): OneInputStreamOperator[BaseRow, BaseRow] = {
    val rowtimeField = deduplicate.getInput.getRowType.getFieldList
      .filter(f => FlinkTypeFactory.isRowtimeIndicatorType(f.getType))
    Preconditions.checkArgument(rowtimeField.nonEmpty)
    val rowtimeIndex = rowtimeField.get(0).getIndex
    if (isMiniBatchDeduplicateEnabled) {
      val trigger = new CountBundleTrigger[BaseRow](miniBatchSize)
      val processFunction = if (isMiniBatchDeduplicateEmitUpdatePerRecordEnabled) {
        new RowTimeMiniBatchRetractOnceDeduplicateFunction(
          rowTypeInfo,
          serializer,
          minRetentionTime,
          rowtimeIndex,
          generateRetraction,
          keepLastRow)
      } else {
        new RowTimeMiniBatchDeduplicateFunction(
          rowTypeInfo,
          serializer,
          minRetentionTime,
          rowtimeIndex,
          generateRetraction,
          keepLastRow)
      }
      new KeyedMapBundleOperator(processFunction, trigger)
    } else {
      val processFunction = new RowTimeDeduplicateFunction(
        rowTypeInfo,
        minRetentionTime,
        rowtimeIndex,
        generateRetraction,
        keepLastRow)
      new KeyedProcessOperator[BaseRow, BaseRow, BaseRow](processFunction)
    }
  }
}

/**
 * Translator to create process time deduplicate operator.
 */
class ProcTimeDeduplicateOperatorTranslator(
    rowTypeInfo: BaseRowTypeInfo,
    serializer: BaseRowSerializer,
    tableConfig: TableConfig,
    deduplicate: StreamExecDeduplicate)
  extends DeduplicateOperatorTranslator(
    rowTypeInfo,
    serializer,
    tableConfig,
    deduplicate) {

  override def createDeduplicateOperator(): OneInputStreamOperator[BaseRow, BaseRow] = {
    if (isMiniBatchDeduplicateEnabled) {
      val trigger = new CountBundleTrigger[BaseRow](miniBatchSize)
      if (keepLastRow) {
        val processFunction = new ProcTimeMiniBatchDeduplicateKeepLastRowFunction(
          rowTypeInfo,
          serializer,
          minRetentionTime,
          generateRetraction)
        new KeyedMapBundleOperator(processFunction, trigger)
      } else {
        val processFunction = new ProcTimeMiniBatchDeduplicateKeepFirstRowFunction(
          serializer,
          minRetentionTime)
        new KeyedMapBundleOperator(processFunction, trigger)
      }
    } else {
      if (keepLastRow) {
        val processFunction = new ProcTimeDeduplicateKeepLastRowFunction(
          rowTypeInfo,
          minRetentionTime,
          generateRetraction)
        new KeyedProcessOperator[BaseRow, BaseRow, BaseRow](processFunction)
      } else {
        val processFunction = new ProcTimeDeduplicateKeepFirstRowFunction(minRetentionTime)
        new KeyedProcessOperator[BaseRow, BaseRow, BaseRow](processFunction)
      }
    }
  }
}
