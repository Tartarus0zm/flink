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

package org.apache.flink.table.planner.utils

import org.apache.flink.table.planner.codegen.GeneratedExpression

import scala.collection.mutable

object FunctionResultTermCache extends Logging {

  val primitiveType2WrapperType: mutable.HashMap[String, String] = mutable.HashMap()
  primitiveType2WrapperType.put("boolean", "Boolean")
  primitiveType2WrapperType.put("char", "Character")
  primitiveType2WrapperType.put("byte", "Byte")
  primitiveType2WrapperType.put("short", "Short")
  primitiveType2WrapperType.put("int", "Integer")
  primitiveType2WrapperType.put("long", "Long")
  primitiveType2WrapperType.put("float", "Float")
  primitiveType2WrapperType.put("double", "Double")

  val resultTermCache: mutable.HashMap[String, FunctionInfoEntry] = mutable.HashMap()

  def cacheFunctionInfoAndJavaTerm(
      udfReference: String,
      operands: Seq[GeneratedExpression],
      javaTerm: String,
      functionResultType: String): Option[FunctionInfoEntry] = {
    val argsNames = operands.map(_.resultTerm).mkString(", ")
    val udfCacheKey = udfReference + "######" + argsNames
    if (resultTermCache.contains(udfCacheKey)) {
      val resultTerm = resultTermCache.get(udfCacheKey)
      LOG.info(s"find the java resultTerm $resultTerm for function $udfCacheKey")
      resultTerm
    } else {
      resultTermCache.put(udfCacheKey,
        new FunctionInfoEntry(udfReference, javaTerm,
          primitiveType2WrapperType.getOrElse(functionResultType, functionResultType)))
    }
  }

  def clearCache(): Unit = {
    LOG.info(s"clear UDF resultTerm cache size = ${resultTermCache.size}")
    resultTermCache.clear()
  }
}

class FunctionInfoEntry(
      val functionReference: String,
      val javaTerm: String,
      val functionResultType: String) {

  def getFunctionReference: String = functionReference
  def getJavaTerm: String = javaTerm
  def getFunctionResultType: String = functionResultType

  override def toString: String = {
    s"""{
       |"functionReference": "$functionReference",
       |"javaTerm": "$javaTerm",
       |"functionResultType": "$functionResultType"
       |}""".stripMargin
  }
}

