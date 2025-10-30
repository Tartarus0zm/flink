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
package org.apache.flink.table.planner.runtime.batch.sql

import org.apache.flink.table.api.config.TableConfigOptions
import org.apache.flink.table.planner.runtime.utils.BatchTestBase
import org.apache.flink.table.planner.runtime.utils.BatchTestBase.row
import org.apache.flink.table.planner.runtime.utils.JavaObjectUDFs._

import org.junit.jupiter.api.Test

/**
 * NOTE: In this class, use new API createTemporaryFunction, it is different from registerFunction
 * in type inference.
 */
class UDFITCase extends BatchTestBase {

  @Test
  def testObjectInput(): Unit = {
    tEnv.createTemporaryFunction("InputObject", new InputObject)
    checkResult("SELECT InputObject(1)", Seq(row(1)))
  }

  @Test
  def testObjectOutput(): Unit = {
    tEnv.createTemporaryFunction("OutputObject", new OutputObject)
    checkResult("SELECT OutputObject('1')", Seq(row(1)))
  }

  @Test
  def testMapObjectOutput(): Unit = {
    tEnv.createTemporaryFunction("StringToObjectMap", new StringToObjectMap)
    checkResult(
      "SELECT StringToObjectMap('a', 1)",
      Seq(row(new java.util.HashMap[String, Integer]() {
        {
          put("a", 1)
        }
      })))
  }

  @Test
  def testMapObjectInput(): Unit = {
    tEnv.createTemporaryFunction("InputMapObject", new InputMapObject)
    tEnv.createTemporaryFunction("StringToObjectMap", new StringToObjectMap)
    checkResult("SELECT InputMapObject(StringToObjectMap('a', 1), 'a')", Seq(row(1)))
  }

  @Test
  def testVarObject(): Unit = {
    tEnv.createTemporaryFunction("VarObject", new VarObject)
    checkResult("SELECT VarObject(1, 2)", Seq(row(2)))
    checkResult("SELECT VarObject(1, 2, 'haha')", Seq(row(3)))
  }

  @Test
  def testAppendVarObject(): Unit = {
    tEnv.createTemporaryFunction("AppendVarObject", new AppendVarObject)
    checkResult("SELECT AppendVarObject('hehe', '1', 'hahah')", Seq(row(7)))
    checkResult("SELECT AppendVarObject('hehe', '1', 1, 3)", Seq(row(8)))
  }

  @Test
  def testObjectInputUDTF(): Unit = {
    tEnv.createTemporaryFunction("InputObjectUDTF", new InputObjectUDTF)
    checkResult("SELECT * FROM TABLE(InputObjectUDTF(1))", Seq(row(1)))
  }

  @Test
  def testVarObjectUDTF(): Unit = {
    tEnv.createTemporaryFunction("VarObjectUDTF", new VarObjectUDTF)
    checkResult("SELECT * FROM TABLE(VarObjectUDTF(1, 2))", Seq(row(2)))
    checkResult("SELECT * FROM TABLE(VarObjectUDTF(1, 2, 'haha'))", Seq(row(3)))
  }

  @Test
  def testAppendVarObjectUDTF(): Unit = {
    tEnv.createTemporaryFunction("AppendVarObjectUDTF", new AppendVarObjectUDTF)
    checkResult("SELECT * FROM TABLE(AppendVarObjectUDTF('hehe', '1', 'hahah'))", Seq(row(7)))
    checkResult("SELECT * FROM TABLE(AppendVarObjectUDTF('hehe', '1', 1, 3))", Seq(row(8)))
  }
}
