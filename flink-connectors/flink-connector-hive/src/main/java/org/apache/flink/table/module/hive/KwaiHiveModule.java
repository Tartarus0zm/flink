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

package org.apache.flink.table.module.hive;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.factories.FunctionDefinitionFactory;
import org.apache.flink.table.functions.FunctionDefinition;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Module to provide Hive built-in and kwai user register metadata. */
public class KwaiHiveModule extends HiveModule {

    private final Map<String, String> temporaryFunction;

    @VisibleForTesting
    public KwaiHiveModule() {
        super();
        this.temporaryFunction = new HashMap<>();
    }

    @VisibleForTesting
    public KwaiHiveModule(String hiveVersion) {
        super(hiveVersion);
        this.temporaryFunction = new HashMap<>();
    }

    public KwaiHiveModule(String hiveVersion, ReadableConfig config, ClassLoader classLoader) {
        super(hiveVersion, config, classLoader);
        this.temporaryFunction = new HashMap<>();
    }

    public void registerTemporaryHiveUDF(String hiveUDFName, Class<?> udfClass) {
        if (BUILT_IN_FUNC_BLACKLIST.contains(hiveUDFName.toLowerCase())) {
            throw new IllegalArgumentException(
                    hiveUDFName + " is in blacklist of built-in function, can not register!");
        }
        this.temporaryFunction.put(hiveUDFName.toLowerCase(), udfClass.getName());
    }

    @Override
    public Set<String> listFunctions() {
        Set<String> functionNames = super.listFunctions();
        functionNames.addAll(temporaryFunction.keySet());
        return functionNames;
    }

    @Override
    public Optional<FunctionDefinition> getFunctionDefinition(String name) {
        if (temporaryFunction.containsKey(name.toLowerCase())) {
            FunctionDefinitionFactory.Context context = () -> classLoader;
            return Optional.of(
                    this.factory.createFunctionDefinitionFromHiveFunction(
                            name, temporaryFunction.get(name.toLowerCase()), context));
        } else {
            return super.getFunctionDefinition(name);
        }
    }
}
