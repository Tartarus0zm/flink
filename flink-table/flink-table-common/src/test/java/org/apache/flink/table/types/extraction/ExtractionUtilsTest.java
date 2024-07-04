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

package org.apache.flink.table.types.extraction;

import org.apache.flink.shaded.guava31.com.google.common.collect.ImmutableList;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

/** Tests {@link ExtractionUtils}. */
public class ExtractionUtilsTest {

    @Test
    void testExtractExecutableNamesWithMultiLocalVariableBlocks() {
        List<String> expectedParameterNames =
                ImmutableList.of("generic", "genericFuture", "listOfGenericFuture", "array");

        // test the local variable is not initialized at first
        List<Method> methods =
                ExtractionUtils.collectMethods(
                        MultiLocalVariableWithoutInitializationClass.class, "method");
        Method method = methods.get(0);
        List<String> parameterNames = ExtractionUtils.extractExecutableNames(method);
        assertThat(parameterNames).isEqualTo(expectedParameterNames);

        // test the local variable is initialized at first
        methods =
                ExtractionUtils.collectMethods(
                        MultiLocalVariableBlocksWithInitializationClass.class, "method");
        method = methods.get(0);
        parameterNames = ExtractionUtils.extractExecutableNames(method);
        assertThat(parameterNames).isEqualTo(expectedParameterNames);
    }

    @Test
    void testExtractExecutableNamesWithParameterNameShadowed() {
        List<String> expectedParameterNames =
                ImmutableList.of(
                        "generic", "result", "genericFuture", "listOfGenericFuture", "array");
        // test the local variable is not initialized at first
        List<Method> methods =
                ExtractionUtils.collectMethods(ParameterNameShadowedClass.class, "method");
        Method method = methods.get(0);
        List<String> parameterNames = ExtractionUtils.extractExecutableNames(method);
        assertThat(parameterNames).isEqualTo(expectedParameterNames);
    }

    /** Test function. */
    public static class ClassBase<T> {

        public void method(
                T generic,
                CompletableFuture<T> genericFuture,
                List<CompletableFuture<T>> listOfGenericFuture,
                T[] array) {}
    }

    /** Test function. */
    public static class LongClass extends ClassBase<Long> {}

    /** Test function. */
    public static class ClassBase2<T> {

        public void method(T generic, List<T> list) {}
    }

    /** Test function. */
    public static class FutureClass extends ClassBase2<CompletableFuture<Long>> {}

    /**
     * A test function that contains multi local variable blocks without initialization at first.
     */
    public static class MultiLocalVariableWithoutInitializationClass extends ClassBase<Long> {

        @Override
        public void method(
                Long generic,
                CompletableFuture<Long> genericFuture,
                List<CompletableFuture<Long>> listOfGenericFuture,
                Long[] array) {
            // don't initialize the local variable
            String localVariable;

            if (generic == null) {
                localVariable = "null";
            } else if (generic < 0) {
                localVariable = "negative";
            } else if (generic > 0) {
                localVariable = "positive";
            } else {
                localVariable = "zero";
            }

            // use the local variable
            System.err.println("localVariable: " + localVariable);
        }
    }

    /** A test function that contains multi local variable blocks with initialization at first. */
    public static class MultiLocalVariableBlocksWithInitializationClass extends ClassBase<Long> {

        @Override
        public void method(
                Long generic,
                CompletableFuture<Long> genericFuture,
                List<CompletableFuture<Long>> listOfGenericFuture,
                Long[] array) {
            // initialize the local variable
            String localVariable = "";

            if (generic == null) {
                localVariable = "null";
            } else if (generic < 0) {
                localVariable = "negative";
            } else if (generic > 0) {
                localVariable = "positive";
            } else {
                localVariable = "zero";
            }

            // use the local variable
            System.err.println("localVariable: " + localVariable);
        }
    }

    /**
     * A test function where one function parameter has the same name as a class member variable
     * within another complex function parameter.
     */
    public static class ParameterNameShadowedClass {

        @SuppressWarnings("unused")
        public void method(
                Long generic,
                // this `result` has the same name as the class member variable in
                // `CompletableFuture`
                Object result,
                CompletableFuture<Long> genericFuture,
                List<CompletableFuture<Long>> listOfGenericFuture,
                Long[] array) {}
    }
}
