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

import org.apache.flink.table.api.config.OptimizerConfigOptions
import org.apache.flink.table.planner.runtime.stream.sql.ReuseDistinctAggMapStateITCase.{DistinctMapStateMode, PartialAggMode}
import org.apache.flink.table.planner.runtime.utils.StreamingWithStateTestBase.StateBackendMode
import org.apache.flink.table.planner.runtime.utils.StreamingWithStateTestBase

import org.junit.runner.RunWith
import org.junit.runners.Parameterized
import org.junit.Before

@RunWith(classOf[Parameterized])
abstract class ReuseDistinctAggMapStateITCase(
    partialAggMode: PartialAggMode,
    reuseMapStateMode: DistinctMapStateMode,
    backend: StateBackendMode)
  extends StreamingWithStateTestBase(backend) {

  @Before
  override def before(): Unit = {
    super.before()

    if (partialAggMode.isPartialAggEnabled) {
      tEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_DISTINCT_AGG_SPLIT_ENABLED, true)
      tEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_MAX_AGG_SPLIT_ENABLED, true)
      tEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_MIN_AGG_SPLIT_ENABLED, true)
      tEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_FIRST_VALUE_AGG_SPLIT_ENABLED, true)
      tEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_LAST_VALUE_AGG_SPLIT_ENABLED, true)
    } else {
      tEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_DISTINCT_AGG_SPLIT_ENABLED, false)
      tEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_MAX_AGG_SPLIT_ENABLED, false)
      tEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_MIN_AGG_SPLIT_ENABLED, false)
      tEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_FIRST_VALUE_AGG_SPLIT_ENABLED, false)
      tEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_LAST_VALUE_AGG_SPLIT_ENABLED, false)
    }

    if (reuseMapStateMode.isReuseEnabled) {
      tEnv.getConfig.getConfiguration.setBoolean(
        OptimizerConfigOptions.TABLE_OPTIMIZER_REUSE_DISTINCT_AGG_MAP_STATE_ENABLED, true)
    }
  }

 }

object ReuseDistinctAggMapStateITCase {

  case class PartialAggMode(isPartialAggEnabled: Boolean) {
    override def toString: String = if (isPartialAggEnabled) "ON" else "OFF"
  }

  val PartialAggOn = PartialAggMode(isPartialAggEnabled = true)
  val PartialAggOff = PartialAggMode(isPartialAggEnabled = false)

  case class DistinctMapStateMode(isReuseEnabled: Boolean) {
    override def toString: String = if (isReuseEnabled) "ON" else "OFF"
  }

  val ReuseDistinctMapStateOn = DistinctMapStateMode(isReuseEnabled = true)
  val ReuseDistinctMapStateOff = DistinctMapStateMode(isReuseEnabled = false)

}
