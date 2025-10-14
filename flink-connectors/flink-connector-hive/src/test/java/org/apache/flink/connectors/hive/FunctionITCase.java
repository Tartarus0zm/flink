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

package org.apache.flink.connectors.hive;

import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.table.module.hive.KwaiHiveModule;
import org.apache.flink.table.planner.factories.utils.TestCollectionTableFactory;
import org.apache.flink.table.planner.runtime.utils.StreamingTestBase;
import org.apache.flink.types.Row;
import org.apache.flink.util.CollectionUtil;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests hive udf. */
@RunWith(Parameterized.class)
public class FunctionITCase extends StreamingTestBase {

    private boolean enableSignatureVerification;

    public FunctionITCase(boolean enableSignatureVerification) {
        this.enableSignatureVerification = enableSignatureVerification;
    }

    @Parameterized.Parameters(name = "enableSignatureVerification={0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[] {false}, new Object[] {true});
    }

    @Test
    public void testNestedHiveGenericUDFWithSignatureVerification() {
        tEnv().getConfig()
                .set(
                        TableConfigOptions
                                .KWAI_TABLE_CONF_FLINK_SQL_FUNCTION_SIGNATURE_VERIFICATION,
                        enableSignatureVerification);

        KwaiHiveModule kwaiHiveModule = new KwaiHiveModule();
        kwaiHiveModule.registerTemporaryHiveUDF(ToJsonGenericUDF.NAME, ToJsonGenericUDF.class);
        kwaiHiveModule.registerTemporaryHiveUDF(
                Json2ArrayMapGenericUDF.NAME, Json2ArrayMapGenericUDF.class);
        tEnv().loadModule("hive", kwaiHiveModule);
        List<Row> sourceData =
                Collections.singletonList(
                        Row.of(
                                1,
                                "[\n"
                                        + "  {\"fruit\": \"苹果\"},\n"
                                        + "  {\"fruit\": \"香蕉\"},\n"
                                        + "  {\"fruit\": \"橙子\"},\n"
                                        + "  {\"year\": 2024},\n"
                                        + "  {\"pi\": 3.14}\n"
                                        + "]"));
        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        String ddl =
                "CREATE TABLE SourceTable(\n"
                        + "\t\ta INT NOT NULL,\n"
                        + "  \tb STRING NOT NULL\n"
                        + ") WITH (\n"
                        + "\t'connector' = 'COLLECTION',\n"
                        + "  'bounded' = 'false'\n"
                        + ")";
        tEnv().executeSql(ddl);
        String sql =
                "select a, "
                        + ToJsonGenericUDF.NAME
                        + "("
                        + Json2ArrayMapGenericUDF.NAME
                        + "(b)[1]) from SourceTable";
        final List<Row> expectedRows = Collections.singletonList(Row.of(1, "{\"fruit\":\"苹果\"}"));
        TableResult tableResult = tEnv().executeSql(sql);
        final List<Row> actualRows = CollectionUtil.iteratorToList(tableResult.collect());
        assertThat(actualRows).isEqualTo(expectedRows);
    }
}
