/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.module.hive;

import org.apache.flink.connectors.hive.Json2ArrayMapGenericUDF;
import org.apache.flink.connectors.hive.ToJsonGenericUDF;
import org.apache.flink.table.functions.FunctionDefinition;

import org.junit.Test;

import java.util.Optional;
import java.util.Set;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Tests for {@link KwaiHiveModule}. */
public class KwaiHiveModuleTest extends HiveModuleTestBase {

    @Override
    protected HiveModule getHiveModule() {
        return new KwaiHiveModule();
    }

    @Override
    protected HiveModule getHiveModule(String hiveVersion) {
        return new KwaiHiveModule(hiveVersion);
    }

    @Test
    public void testRegisterTemporaryHiveUDFAddsName() {
        KwaiHiveModule module = (KwaiHiveModule) getHiveModule();
        module.registerTemporaryHiveUDF("MyUdf", Json2ArrayMapGenericUDF.class);
        assertTrue(module.listFunctions().contains("myudf"));
    }

    @Test
    public void testRegisterTemporaryHiveUDFBlacklistThrows() {
        KwaiHiveModule module = (KwaiHiveModule) getHiveModule();

        Set<String> blacklist = HiveModule.BUILT_IN_FUNC_BLACKLIST;

        try {
            module.registerTemporaryHiveUDF(
                    blacklist.iterator().next(), Json2ArrayMapGenericUDF.class);
            fail("Expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            // expected
        }
    }

    @Test
    public void testListFunctionsIncludesTemporaryFunctions() {
        KwaiHiveModule module = (KwaiHiveModule) getHiveModule();
        module.registerTemporaryHiveUDF("Json2ArrayMapGenericUDF", Json2ArrayMapGenericUDF.class);
        module.registerTemporaryHiveUDF("ToJsonGenericUDF", ToJsonGenericUDF.class);

        Set<String> functions = module.listFunctions();
        assertTrue(functions.contains("Json2ArrayMapGenericUDF".toLowerCase()));
        assertTrue(functions.contains("ToJsonGenericUDF".toLowerCase()));
    }

    @Test
    public void testGetFunctionDefinitionReturnsForTemporaryFunction() {
        KwaiHiveModule module = (KwaiHiveModule) getHiveModule();
        module.registerTemporaryHiveUDF("MyUdf", Json2ArrayMapGenericUDF.class);

        Optional<FunctionDefinition> def = module.getFunctionDefinition("MyUdf");
        assertTrue(def.isPresent());
        assertNotNull(def.get());
    }

    @Test
    public void testGetFunctionDefinitionForUnknownReturnsEmpty() {
        KwaiHiveModule module = (KwaiHiveModule) getHiveModule();
        Optional<FunctionDefinition> def = module.getFunctionDefinition("nonexistent_func_12345");
        assertFalse(def.isPresent());
    }
}
