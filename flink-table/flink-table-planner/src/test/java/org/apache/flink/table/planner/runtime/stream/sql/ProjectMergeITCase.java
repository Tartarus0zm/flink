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

package org.apache.flink.table.planner.runtime.stream.sql;

import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.table.planner.factories.utils.TestCollectionTableFactory;
import org.apache.flink.table.planner.runtime.utils.StreamingTestBase;
import org.apache.flink.types.Row;
import org.apache.flink.util.CollectionUtil;

import org.junit.Test;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for verifying the behavior of ProjectMergeRule.
 *
 * <p>This test case ensures that enabling or disabling the ProjectMerge rule via {@link
 * TableConfigOptions#PROJECT_MERGE_ENABLED} produces the correct query results and different
 * execution plans when appropriate.
 */
public class ProjectMergeITCase extends StreamingTestBase {
    @Test
    public void testDisableProjectMerge() {
        tEnv().getConfig().set(TableConfigOptions.PROJECT_MERGE_ENABLED, false);
        List<Row> sourceData =
                Arrays.asList(
                        Row.of(1, "1000", "1222"),
                        Row.of(2, "1", "2222"),
                        Row.of(3, "2000", "33333"),
                        Row.of(1, "2", "33333"),
                        Row.of(2, "3000", "33333"));
        final List<Row> expecteResult =
                Arrays.asList(
                        Row.of(1, "1000", "1222", 1, false, true),
                        Row.of(2, "1", "2222", 0, true, false),
                        Row.of(3, "2000", "33333", 1, false, true),
                        Row.of(1, "2", "33333", 1, false, true),
                        Row.of(2, "3000", "33333", 0, true, false));
        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        String ddl =
                "CREATE TABLE SourceTable(\n"
                        + "\t\ta INT,\n"
                        + "  \tb STRING,\n"
                        + "  \tc STRING\n"
                        + ") WITH (\n"
                        + "\t'connector' = 'COLLECTION',\n"
                        + "  'bounded' = 'false'\n"
                        + ")";
        tEnv().executeSql(ddl);
        String sql =
                "SELECT \n"
                        + "  a,\n"
                        + "  b,\n"
                        + "  c,\n"
                        + "  d,\n"
                        + "  e,\n"
                        + "  CASE \n"
                        + "    WHEN e = TRUE THEN FALSE \n"
                        + "    WHEN e = FALSE THEN TRUE \n"
                        + "  END AS f\n"
                        + "FROM (\n"
                        + "  SELECT \n"
                        + "    a,\n"
                        + "    b,\n"
                        + "    c,\n"
                        + "    d,\n"
                        + "    CASE \n"
                        + "      WHEN d = 0 THEN TRUE \n"
                        + "      WHEN d = 1 THEN FALSE \n"
                        + "    END AS e\n"
                        + "  FROM (\n"
                        + "    SELECT \n"
                        + "      a,\n"
                        + "      b,\n"
                        + "      c,\n"
                        + "      CASE \n"
                        + "        WHEN a % 2 = 0 THEN 0 \n"
                        + "        ELSE 1 \n"
                        + "      END AS d\n"
                        + "    FROM (\n"
                        + "      SELECT a, b, c \n"
                        + "      FROM SourceTable\n"
                        + "    ) InnerLayer\n"
                        + "  ) MidLayer\n"
                        + ") OuterLayer;\n";
        TableResult tableResult = tEnv().executeSql(sql);
        List<Row> actualRows = CollectionUtil.iteratorToList(tableResult.collect());
        assertThat(actualRows).isEqualTo(expecteResult);
    }

    @Test
    public void testProjectMergePlanDifference() {
        List<Row> sourceData =
                Arrays.asList(
                        Row.of(1, "1000", "1222"),
                        Row.of(2, "1", "2222"),
                        Row.of(3, "2000", "33333"),
                        Row.of(1, "2", "33333"),
                        Row.of(2, "3000", "33333"));
        final List<Row> expectedResult =
                Arrays.asList(
                        Row.of(1, "1000", "1222", 1, false, true),
                        Row.of(2, "1", "2222", 0, true, false),
                        Row.of(3, "2000", "33333", 1, false, true),
                        Row.of(1, "2", "33333", 1, false, true),
                        Row.of(2, "3000", "33333", 0, true, false));
        final String expectedPlanWithProjectMerge =
                "== Abstract Syntax Tree ==\n"
                        + "LogicalProject(a=[$0], b=[$1], c=[$2], d=[$3], e=[$4], f=[OR(AND(IS FALSE($4), IS NOT TRUE($4)), AND(null, IS NOT TRUE($4), IS NOT FALSE($4)))])\n"
                        + "+- LogicalProject(a=[$0], b=[$1], c=[$2], d=[$3], e=[OR(=($3, 0), AND(null, <>($3, 1)))])\n"
                        + "   +- LogicalProject(a=[$0], b=[$1], c=[$2], d=[CASE(=(MOD($0, 2), 0), 0, 1)])\n"
                        + "      +- LogicalProject(a=[$0], b=[$1], c=[$2])\n"
                        + "         +- LogicalTableScan(table=[[default_catalog, default_database, SourceTable, source: [CollectionTableSource(a, b, c)]]])\n"
                        + "\n"
                        + "== Optimized Physical Plan ==\n"
                        + "Calc(select=[a, b, c, CASE(=(MOD(a, 2), 0), 0, 1) AS d, OR(IS TRUE(=(MOD(a, 2), 0)), AND(null:BOOLEAN, IS TRUE(=(MOD(a, 2), 0)))) AS e, OR(AND(IS FALSE(OR(IS TRUE(=(MOD(a, 2), 0)), AND(null:BOOLEAN, IS TRUE(=(MOD(a, 2), 0))))), IS NOT TRUE(OR(IS TRUE(=(MOD(a, 2), 0)), AND(null:BOOLEAN, IS TRUE(=(MOD(a, 2), 0)))))), AND(null:BOOLEAN, IS NOT TRUE(OR(IS TRUE(=(MOD(a, 2), 0)), AND(null:BOOLEAN, IS TRUE(=(MOD(a, 2), 0))))), IS TRUE(=(MOD(a, 2), 0)))) AS f])\n"
                        + "+- LegacyTableSourceScan(table=[[default_catalog, default_database, SourceTable, source: [CollectionTableSource(a, b, c)]]], fields=[a, b, c])\n"
                        + "\n"
                        + "== Optimized Execution Plan ==\n"
                        + "Calc(select=[a, b, c, CASE((MOD(a, 2) = 0), 0, 1) AS d, ((MOD(a, 2) = 0) IS TRUE OR (null:BOOLEAN AND (MOD(a, 2) = 0) IS TRUE)) AS e, ((((MOD(a, 2) = 0) IS TRUE OR (null:BOOLEAN AND (MOD(a, 2) = 0) IS TRUE)) IS FALSE AND ((MOD(a, 2) = 0) IS TRUE OR (null:BOOLEAN AND (MOD(a, 2) = 0) IS TRUE)) IS NOT TRUE) OR (null:BOOLEAN AND ((MOD(a, 2) = 0) IS TRUE OR (null:BOOLEAN AND (MOD(a, 2) = 0) IS TRUE)) IS NOT TRUE AND (MOD(a, 2) = 0) IS TRUE)) AS f])\n"
                        + "+- LegacyTableSourceScan(table=[[default_catalog, default_database, SourceTable, source: [CollectionTableSource(a, b, c)]]], fields=[a, b, c])\n";
        final String expectedPlanWithoutProjectMerge =
                "== Abstract Syntax Tree ==\n"
                        + "LogicalProject(a=[$0], b=[$1], c=[$2], d=[$3], e=[$4], f=[OR(AND(IS FALSE($4), IS NOT TRUE($4)), AND(null, IS NOT TRUE($4), IS NOT FALSE($4)))])\n"
                        + "+- LogicalProject(a=[$0], b=[$1], c=[$2], d=[$3], e=[OR(=($3, 0), AND(null, <>($3, 1)))])\n"
                        + "   +- LogicalProject(a=[$0], b=[$1], c=[$2], d=[CASE(=(MOD($0, 2), 0), 0, 1)])\n"
                        + "      +- LogicalProject(a=[$0], b=[$1], c=[$2])\n"
                        + "         +- LogicalTableScan(table=[[default_catalog, default_database, SourceTable, source: [CollectionTableSource(a, b, c)]]])\n"
                        + "\n"
                        + "== Optimized Physical Plan ==\n"
                        + "Calc(select=[a, b, c, d, e, OR(AND(IS FALSE(e), IS NOT TRUE(e)), AND(null:BOOLEAN, IS NOT TRUE(e), IS NOT FALSE(e))) AS f])\n"
                        + "+- Calc(select=[a, b, c, d, OR(=(d, 0), AND(null:BOOLEAN, <>(d, 1))) AS e])\n"
                        + "   +- Calc(select=[a, b, c, CASE(=(MOD(a, 2), 0), 0, 1) AS d])\n"
                        + "      +- LegacyTableSourceScan(table=[[default_catalog, default_database, SourceTable, source: [CollectionTableSource(a, b, c)]]], fields=[a, b, c])\n"
                        + "\n"
                        + "== Optimized Execution Plan ==\n"
                        + "Calc(select=[a, b, c, d, e, ((e IS FALSE AND e IS NOT TRUE) OR (null:BOOLEAN AND e IS NOT TRUE AND e IS NOT FALSE)) AS f])\n"
                        + "+- Calc(select=[a, b, c, d, ((d = 0) OR (null:BOOLEAN AND (d <> 1))) AS e])\n"
                        + "   +- Calc(select=[a, b, c, CASE((MOD(a, 2) = 0), 0, 1) AS d])\n"
                        + "      +- LegacyTableSourceScan(table=[[default_catalog, default_database, SourceTable, source: [CollectionTableSource(a, b, c)]]], fields=[a, b, c])\n";
        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        String ddl =
                "CREATE TABLE SourceTable(\n"
                        + "\t\ta INT,\n"
                        + "  \tb STRING,\n"
                        + "  \tc STRING\n"
                        + ") WITH (\n"
                        + "\t'connector' = 'COLLECTION',\n"
                        + "  'bounded' = 'false'\n"
                        + ")";
        tEnv().executeSql(ddl);
        String sql =
                "SELECT \n"
                        + "  a,\n"
                        + "  b,\n"
                        + "  c,\n"
                        + "  d,\n"
                        + "  e,\n"
                        + "  CASE \n"
                        + "    WHEN e = TRUE THEN FALSE \n"
                        + "    WHEN e = FALSE THEN TRUE \n"
                        + "  END AS f\n"
                        + "FROM (\n"
                        + "  SELECT \n"
                        + "    a,\n"
                        + "    b,\n"
                        + "    c,\n"
                        + "    d,\n"
                        + "    CASE \n"
                        + "      WHEN d = 0 THEN TRUE \n"
                        + "      WHEN d = 1 THEN FALSE \n"
                        + "    END AS e\n"
                        + "  FROM (\n"
                        + "    SELECT \n"
                        + "      a,\n"
                        + "      b,\n"
                        + "      c,\n"
                        + "      CASE \n"
                        + "        WHEN a % 2 = 0 THEN 0 \n"
                        + "        ELSE 1 \n"
                        + "      END AS d\n"
                        + "    FROM (\n"
                        + "      SELECT a, b, c \n"
                        + "      FROM SourceTable\n"
                        + "    ) InnerLayer\n"
                        + "  ) MidLayer\n"
                        + ") OuterLayer;\n";
        tEnv().getConfig().set(TableConfigOptions.PROJECT_MERGE_ENABLED, true);
        String planWithProjectMerge = tEnv().explainSql(sql);
        assertThat(planWithProjectMerge).isEqualTo(expectedPlanWithProjectMerge);
        TableResult tableResultWithProjectMerge = tEnv().executeSql(sql);
        List<Row> rowsWithProjectMerge =
                CollectionUtil.iteratorToList(tableResultWithProjectMerge.collect());
        tEnv().getConfig().set(TableConfigOptions.PROJECT_MERGE_ENABLED, false);
        String planWithoutProjectMerge = tEnv().explainSql(sql);
        assertThat(planWithoutProjectMerge).isEqualTo(expectedPlanWithoutProjectMerge);
        TableResult tableResultWithOutProjectMerge = tEnv().executeSql(sql);
        List<Row> rowsWithoutProjectMerge =
                CollectionUtil.iteratorToList(tableResultWithOutProjectMerge.collect());
        assertThat(rowsWithProjectMerge)
                .isEqualTo(rowsWithoutProjectMerge)
                .isEqualTo(expectedResult);
    }
}
