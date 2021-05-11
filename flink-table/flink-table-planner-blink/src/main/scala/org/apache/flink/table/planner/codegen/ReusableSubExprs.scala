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

package org.apache.flink.table.codegen

import org.apache.flink.table.codegen.ReusableSubExprs._

import org.apache.calcite.rex.{RexCall, RexNode, RexVisitorImpl}
import org.apache.calcite.sql.SqlKind

import scala.collection.JavaConversions._
import scala.collection.mutable

import java.util.{ArrayList => JList}

/**
 * This class is used to compute the common subexpressions reusing mapping in condition
 * and projects of a `Calc`. Expression trees are considered equal if they have same
 * inputs and same result.
 *
 * <p> For a given expression, e.g., P = A AND (B1 OR B2) AND (C < 10), it can be described
 * as an expression tree:
 *
 *         (AND)                                   (AND, A)
 *        /     \                                         \
 *      (A)   (AND)                                    (AND, B1)
 *           /     \                                   /       \
 *         (OR)    (<)              -->>             (OR)    (C < 10)
 *        /   \    /  \                                 \
 *     (B1) (B2) (C) (10)                              (B2)
 *
 *      Expression Tree                               Scope Tree
 *
 * <p> Considering the semantics of 'AND', when expression 'P' is evaluated, the left most subExpr
 * 'A' will be anyway evaluated as well, so we pull expression 'A' up to the parent node 'AND',
 * as shown in the right tree above, and we call (AND, A) as a <strong>Scope</strong>, which is
 * similarly for (And, B1). As for expression 'C < 10', when it's evaluated, all of it's subExprs
 * must be evaluated as well, so we pull all its subExprs up the same scope.
 *
 * <p> After reviewing the semantics of all SqlOperator, the following constructing rules for scope
 * tree can be concluded, and these rules are recursively defined.
 * 1. For predicate expression (AND, OR), it is described as a binary tree, and its left most child
 * can be pulled up to its parent scope.
 * 2. For conditional expression (CASE-WHEN, COALESCE, IF), it is described as a trident tree, and
 * its predicate child can be pulled up to its parent scope.
 * 3. For other expression (+, -, >, <, ...), all of its children can be pulled up to its parent
 * scope.
 *
 * <p> After the pulling up procedure, we get a scope tree. In the scope tree, expressions in
 * parent scope can be reused by expressions in the child scope.
 *
 * <p> More examples: CASE-WHEN expression.
 *
 * P =  CASE WHEN A THEN s1
 *           WHEN B THEN s2
 *           WHEN C THEN s3
 *           ELSE s4
 *       END
 *
 * Its expression tree and scope tree are shown as following:
 *
 *         (CASE)                                  (CASE, A)
 *        /  |   \                                    |    \
 *     (A) (s1) (CASE)                              (s1)  (CASE, B)
 *             /  |   \              -->>                    |    \
 *          (B) (s2) (CASE)                                 (s2) (CASE, C)
 *                  /  |   \                                        |    \
 *               (C) (s3) (s4)                                     (s3)  (s4)
 *
 *       Expression Tree                                 Scope Tree
 *
 * Note: This is heavily inspired by the ReusableSubExprs from Blink.
 */
class ReusableSubExprs {
  // subExpression -> subExpression to be reused,
  // use the identityHashCode of the expression as key/value.
  private val reusableExprMap = mutable.HashMap.empty[Int, Int]
  // reusable subexpressions = `reusableExprMap.values()`
  private val reusableExprs = mutable.HashSet.empty[Int]

  // reusable subexpressions in each scope.
  private val scopeExprList = mutable.Stack(new JList[String]())
  // all reusable subexpressions and their digest mapping,
  // a snapshot of `scopeExprList` for quick searching.
  private val exprDigestMap = mutable.HashMap.empty[String, RexCall]

  def enterScope(): Unit = {
    scopeExprList.push(new JList[String]())
  }

  def exitScope(): Unit = {
    val exprList = scopeExprList.pop()
    exprList.foreach(p => exprDigestMap.remove(p))
  }

  // a visitor for traversing the expression tree to find the reusable subexpressions.
  private val commonExprShuttle = new RexVisitorImpl[Unit](true) {
    override def visitCall(call: RexCall): Unit = {
      val reusable = call.getOperator.isDeterministic &&
        !call.getOperator.isDynamicFunction

      var exprReused = false
      if (reusable) {
        val exprKey = getReusableExpressionKey(call)
        // find the expression from root scope to parent scope
        // which can be reused for current expression.
        val commonExpr = exprDigestMap.get(exprKey)
        if (commonExpr.isDefined) {
          exprReused = true
          val reusableExprId = System.identityHashCode(commonExpr.get)
          reusableExprMap.put(System.identityHashCode(call), reusableExprId)
          reusableExprs.add(reusableExprId)
        } else {
          scopeExprList.top.add(exprKey)
          exprDigestMap.put(exprKey, call)
        }
      }

      // do not need recurse into expression's children if it reuses other expr.
      if (!exprReused) {
        call.getOperands.zipWithIndex foreach {
          case (node: RexNode, idx) =>
            // enter child scope from the second operand of Conditional/Predicate expr,
            // because the left most operand is pulling up to the root scope.
            if ((isPredicateExpr(call) || isConditionalExpr(call)) && idx > 0) {
              enterScope()
            }

            // visit the subExpr recursively.
            node.accept(this)

            if (isPredicateExpr(call) && idx == call.getOperands.size - 1) {
              // all subExprs of the predicate expr have been visited, pop all parent scopes.
              (1 until call.getOperands.size).foreach(_ => exitScope())
            } else if (isConditionalExpr(call)) {
              if (idx % 2 == 1) {
                // its an result subExpr of the conditional expression, can not be reused by
                // the following subExprs, so pop the expr set right after exiting its scope.
                exitScope()
              } else if (idx == call.getOperands.size() - 1) {
                // all subExprs of the conditional expr have been visited, pop all parent scopes.
                (0 until call.getOperands.size / 2).foreach(_ => exitScope())
              }
            }
          case _ => // ok
        }
      }
    }
  }

  /** call expression is 'AND' or 'OR'. */
  def isPredicateExpr(call: RexCall): Boolean =
    call.isA(SqlKind.AND) || call.isA(SqlKind.OR)

  /** call expression is 'CASE WHEN' or 'COALESCE' or 'IF'. */
  def isConditionalExpr(call: RexCall): Boolean =
    call.isA(SqlKind.CASE) || call.isA(SqlKind.COALESCE) ||
      call.getOperator.getName.equalsIgnoreCase("if")

  def addExpr(node: RexNode): Unit = node.accept(commonExprShuttle)

  /** get the reused expression for the given expression. */
  def getReusedSubExpr(node: RexCall): Option[Int] = {
    reusableExprMap.get(System.identityHashCode(node))
  }

  /** check whether the given expression can be reused by other expressions. */
  def isReusableSubExpr(node: RexCall): Boolean = {
    reusableExprs.contains(System.identityHashCode(node))
  }

  /** validate the correctness of expression reusing. */
  def validateAndClear(): Unit = {
    // after building `ReusableSubExprs`, there should be only one scope
    // expression set in the stack.
    assert(scopeExprList.size == 1)
    scopeExprList.clear()
    exprDigestMap.clear()
  }
}

object ReusableSubExprs {
  def getReusableExpressionKey(call: RexCall): String =
    call.toString + " | " + call.`type`.getFullTypeString
}
