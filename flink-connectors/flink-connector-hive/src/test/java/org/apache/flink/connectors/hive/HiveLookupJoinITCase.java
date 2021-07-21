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

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableUtils;
import org.apache.flink.table.api.java.StreamTableEnvironment;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.hive.HiveCatalog;
import org.apache.flink.table.catalog.hive.HiveTestUtils;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.GenericRow;
import org.apache.flink.table.factories.TableFactory;
import org.apache.flink.table.filesystem.FileSystemLookupFunction;
import org.apache.flink.table.filesystem.FileSystemOptions;
import org.apache.flink.table.filesystem.PartitionFetcher;
import org.apache.flink.table.filesystem.PartitionReader;
import org.apache.flink.table.runtime.types.InternalSerializers;
import org.apache.flink.types.Row;

import com.klarna.hiverunner.HiveShell;
import com.klarna.hiverunner.annotations.HiveSQL;
import org.apache.hadoop.hive.conf.HiveConf;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

import static org.apache.flink.connectors.hive.HiveOptions.TABLE_EXEC_HIVE_LOOKUP_SOURCE_ENABLE;
import static org.apache.flink.table.filesystem.FileSystemOptions.PARTITION_TIME_EXTRACTOR_KIND;
import static org.apache.flink.table.filesystem.FileSystemOptions.PARTITION_TIME_EXTRACTOR_TIMESTAMP_PATTERN;
import static org.apache.flink.table.filesystem.FileSystemOptions.STREAMING_SOURCE_MONITOR_INTERVAL;
import static org.apache.flink.table.filesystem.FileSystemOptions.STREAMING_SOURCE_PARTITION_INCLUDE;
import static org.apache.flink.table.filesystem.FileSystemOptions.STREAMING_SOURCE_PARTITION_ORDER;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Test lookup join of hive tables.
 */
@RunWith(FlinkStandaloneHiveRunner.class)
public class HiveLookupJoinITCase {

	private static String defaultCatalogName;
	private static String defaultDBName;
	private static final String HIVE_CATALOG_NAME = "hive";
	private static final String HIVE_DATABASE_NAME = "mydb";
	private static final List<Row> LEFT_DATA = new ArrayList<>();
	private static final RowTypeInfo LEFT_DATA_TYPE_INFO = new RowTypeInfo(
		new TypeInformation[]{Types.INT, Types.STRING},
		new String[]{"x", "y"}
	);
	@HiveSQL(files = {})
	private static HiveShell hiveShell;
	private static HiveCatalog hiveCatalog;
	private static HiveConf hiveConf;
	private static StreamTableEnvironment tableEnv;

	static {
		LEFT_DATA.add(Row.of(1, "a"));
		LEFT_DATA.add(Row.of(1, "c"));
		LEFT_DATA.add(Row.of(2, "b"));
		LEFT_DATA.add(Row.of(3, "c"));
		LEFT_DATA.add(Row.of(4, "d"));
	}

	@BeforeClass
	public static void setup() {
		StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
		EnvironmentSettings settings =
			EnvironmentSettings.newInstance().useBlinkPlanner().inStreamingMode().build();
		tableEnv = StreamTableEnvironment.create(env, settings);

		defaultCatalogName = tableEnv.getCurrentCatalog();
		defaultDBName = tableEnv.getCurrentDatabase();

		Table left = tableEnv.fromDataStream(
			env.fromCollection(LEFT_DATA).returns(LEFT_DATA_TYPE_INFO),
			"x, y, proctime.proctime");
		tableEnv.registerTable("probe", left);

		hiveConf = hiveShell.getHiveConf();
		hiveCatalog = HiveTestUtils.createHiveCatalog(hiveConf);
		hiveCatalog.open();

		tableEnv.registerCatalog(HIVE_CATALOG_NAME, hiveCatalog);
		tableEnv.sqlUpdate("USE CATALOG " + HIVE_CATALOG_NAME);
		tableEnv.sqlUpdate("CREATE DATABASE " + HIVE_DATABASE_NAME);
		tableEnv.sqlUpdate("USE " + HIVE_DATABASE_NAME);
		// create parameters when create hive table
		hiveShell.execute(
			String.format(
				"create table mydb.bounded_table (x int, y string, z int) tblproperties ('%s'='5min','%s'='true')",
				FileSystemOptions.LOOKUP_JOIN_CACHE_TTL.key(),
				TABLE_EXEC_HIVE_LOOKUP_SOURCE_ENABLE.key()));

		// create the hive partitioned table
		hiveShell.execute(
			String.format("create table mydb.bounded_partition_table (x int, y string, z int) partitioned by ("
					+ " pt_year string, pt_mon string, pt_day string) "
					+ " tblproperties ('%s'='5min','%s'='true')",
				FileSystemOptions.LOOKUP_JOIN_CACHE_TTL.key(),
				TABLE_EXEC_HIVE_LOOKUP_SOURCE_ENABLE.key()));

		// create the hive partitioned table
		hiveShell.execute(
			String.format("create table mydb.partition_table (x int, y string, z int) partitioned by ("
					+ " pt_year string, pt_mon string, pt_day string)"
					+ " tblproperties ('%s'='latest','%s'='partition-name','%s'='2h','%s'='true')",
				STREAMING_SOURCE_PARTITION_INCLUDE.key(),
				STREAMING_SOURCE_PARTITION_ORDER.key(),
				STREAMING_SOURCE_MONITOR_INTERVAL.key(),
				TABLE_EXEC_HIVE_LOOKUP_SOURCE_ENABLE.key()));

		// create the hive partitioned table3 which uses default 'partition-name'.
		hiveShell.execute(
			String.format("create table mydb.partition_table_1 (x int, y string, z int) partitioned by ("
					+ " pt_year string, pt_mon string, pt_day string)"
					+ " tblproperties ('%s'='latest','%s'='2h','%s'='true')",
				FileSystemOptions.STREAMING_SOURCE_PARTITION_INCLUDE.key(),
				FileSystemOptions.STREAMING_SOURCE_MONITOR_INTERVAL.key(),
				TABLE_EXEC_HIVE_LOOKUP_SOURCE_ENABLE.key()));

		// create the hive partitioned table3 which uses 'partition-time'.
		hiveShell.execute(
			String.format(
				"create table mydb.partition_table_2 (x int, y string, z int) partitioned by ("
					+ " pt_year string, pt_mon string, pt_day string)"
					+ " tblproperties ('%s'='latest','%s'='12h','%s'='partition-name','%s'='default','%s'='$pt_year-$pt_mon-$pt_day 00:00:00','%s'='true')",
				STREAMING_SOURCE_PARTITION_INCLUDE.key(),
				STREAMING_SOURCE_MONITOR_INTERVAL.key(),
				STREAMING_SOURCE_PARTITION_ORDER.key(),
				PARTITION_TIME_EXTRACTOR_KIND.key(),
				PARTITION_TIME_EXTRACTOR_TIMESTAMP_PATTERN.key(),
				TABLE_EXEC_HIVE_LOOKUP_SOURCE_ENABLE.key()));

		// create the hive partitioned table3 which uses 'create-time'.
		hiveShell.execute(
			String.format("create table mydb.partition_table_3 (x int, y string, z int) partitioned by ("
					+ " pt_year string, pt_mon string, pt_day string)"
					+ " tblproperties ('%s'='latest','%s'='create-time','%s'='true')",
				STREAMING_SOURCE_PARTITION_INCLUDE.key(),
				STREAMING_SOURCE_PARTITION_ORDER.key(),
				TABLE_EXEC_HIVE_LOOKUP_SOURCE_ENABLE.key()));
	}

	@AfterClass
	public static void tearDown() {
		if (null != hiveCatalog) {
			hiveCatalog.close();
		}
	}

	@Test
	public void testLookupOptions() throws Exception {
		FileSystemLookupFunction<HiveTablePartition> lookupFunction1 = getLookupFunction("bounded_table");
		FileSystemLookupFunction<HiveTablePartition> lookupFunction2 = getLookupFunction("partition_table");
		lookupFunction1.open(null);
		lookupFunction2.open(null);

		// verify lookup cache TTL option is properly configured
		assertEquals(Duration.ofMinutes(5), lookupFunction1.getReloadInterval());
		assertEquals(Duration.ofMinutes(120), lookupFunction2.getReloadInterval());
	}

	@Test
	public void testPartitionFetcherAndReader() throws Exception {
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table")
			.addRow(new Object[]{1, "a", 8})
			.commit("pt_year=2019,pt_mon='08',pt_day='01'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table")
			.addRow(new Object[]{1, "a", 10})
			.addRow(new Object[]{2, "a", 21})
			.addRow(new Object[]{2, "b", 22})
			.commit("pt_year=2020,pt_mon='08',pt_day='31'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table")
			.addRow(new Object[]{3, "c", 33})
			.commit("pt_year=2020,pt_mon='09',pt_day='01'");
		FileSystemLookupFunction<HiveTablePartition> lookupFunction = getLookupFunction("partition_table");
		lookupFunction.open(null);

		PartitionFetcher<HiveTablePartition> fetcher = lookupFunction.getPartitionFetcher();
		PartitionFetcher.Context<HiveTablePartition> context = lookupFunction.getFetcherContext();
		List<HiveTablePartition> partitions = fetcher.fetch(context);
		// fetch latest partition by partition-name
		assertEquals(1, partitions.size());

		PartitionReader<HiveTablePartition, BaseRow> reader = lookupFunction.getPartitionReader();
		reader.open(partitions);

		List<BaseRow> res = new ArrayList<>();
		ObjectIdentifier tableIdentifier = ObjectIdentifier.of(tableEnv.getCurrentCatalog(), tableEnv.getCurrentDatabase(), "partition_table");
		CatalogTable catalogTable = (CatalogTable) tableEnv.getCatalog(tableEnv.getCurrentCatalog()).get().getTable(tableIdentifier.toObjectPath());
		GenericRow reuse = new GenericRow(catalogTable.getSchema().getFieldCount());
		TypeSerializer<BaseRow> serializer = InternalSerializers.create(catalogTable.getSchema().toRowDataType().getLogicalType(), new ExecutionConfig());

		BaseRow row;
		while ((row = reader.read(reuse)) != null) {
			res.add(serializer.copy(row));
		}
		res.sort(Comparator.comparingInt(o -> o.getInt(0)));
		assertEquals("[(+|3,c,33,2020,09,01)]", res.toString());
	}

	@Test
	public void testLookupJoinBoundedTable() throws Exception {
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "bounded_table")
			.addRow(new Object[]{1, "a", 10})
			.addRow(new Object[]{2, "a", 21})
			.addRow(new Object[]{2, "b", 22})
			.addRow(new Object[]{3, "c", 33})
			.commit();
		Table table = tableEnv.sqlQuery(
			String.format(
				"select p.x, p.y, b.z from %s.%s.probe as p " +
					" join bounded_table for system_time as of p.proctime as b on p.x=b.x and p.y=b.y",
				defaultCatalogName,
				defaultDBName));
		List<Row> results = TableUtils.collectToList(table);
		assertEquals("[1,a,10, 2,b,22, 3,c,33]", results.toString());
	}

	@Test
	public void testLookupJoinBoundedPartitionedTable() throws Exception {
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "bounded_partition_table")
			.addRow(new Object[]{1, "a", 8})
			.commit("pt_year=2019,pt_mon='08',pt_day='01'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "bounded_partition_table")
			.addRow(new Object[]{1, "a", 10})
			.addRow(new Object[]{2, "a", 21})
			.addRow(new Object[]{2, "b", 22})
			.commit("pt_year=2020,pt_mon='08',pt_day='31'");

		Table table = tableEnv.sqlQuery(
			String.format(
				"select p.x, p.y, b.z, b.pt_year, b.pt_mon, b.pt_day from %s.%s.probe as p" +
					" join bounded_partition_table for system_time as of p.proctime as b on p.x=b.x and p.y=b.y",
				defaultCatalogName,
				defaultDBName));
		List<Row> results = TableUtils.collectToList(table);
		assertEquals("[1,a,8,2019,08,01, 1,a,10,2020,08,31, 2,b,22,2020,08,31]", results.toString());
	}

	@Test
	public void testLookupJoinPartitionedTable() throws Exception {
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_1")
			.addRow(new Object[]{1, "a", 8})
			.commit("pt_year=2019,pt_mon='09',pt_day='01'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_1")
			.addRow(new Object[]{1, "a", 10})
			.addRow(new Object[]{2, "a", 21})
			.addRow(new Object[]{2, "b", 22})
			.addRow(new Object[]{3, "c", 33})
			.commit("pt_year=2020,pt_mon='09',pt_day='31'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_1")
			.addRow(new Object[]{1, "a", 101})
			.addRow(new Object[]{2, "a", 121})
			.addRow(new Object[]{2, "b", 122})
			.commit("pt_year=2020,pt_mon='08',pt_day='01'");

		Table table = tableEnv.sqlQuery(
			String.format(
			"select p.x, p.y, b.z, b.pt_year, b.pt_mon, b.pt_day from %s.%s.probe as p" +
				" join partition_table_1 for system_time as of p.proctime as b on p.x=b.x and p.y=b.y",
				defaultCatalogName,
				defaultDBName));
		List<Row> results = TableUtils.collectToList(table);
		assertEquals("[1,a,10,2020,09,31, 2,b,22,2020,09,31, 3,c,33,2020,09,31]", results.toString());
	}

	@Test
	public void testLookupJoinPartitionedTableWithPartitionTime() throws Exception {
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_2")
			.addRow(new Object[]{1, "a", 8})
			.commit("pt_year=2020,pt_mon='08',pt_day='01'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_2")
			.addRow(new Object[]{1, "a", 10})
			.addRow(new Object[]{2, "b", 22})
			.commit("pt_year=2020,pt_mon='08',pt_day='31'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_2")
			.addRow(new Object[]{2, "a", 21})
			.commit("pt_year=2019,pt_mon='08',pt_day='31'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_2")
			.addRow(new Object[]{3, "c", 33})
			.commit("pt_year=2017,pt_mon='08',pt_day='31'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_2")
			.addRow(new Object[]{1, "a", 101})
			.commit("pt_year=2017,pt_mon='09',pt_day='01'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_2")
			.addRow(new Object[]{2, "a", 121})
			.addRow(new Object[]{2, "b", 122})
			.commit("pt_year=2019,pt_mon='09',pt_day='01'");

		Table table = tableEnv.sqlQuery(
			String.format(
			"select p.x, p.y, b.z, b.pt_year, b.pt_mon, b.pt_day from %s.%s.probe as p" +
				" join partition_table_2 for system_time as of p.proctime as b on p.x=b.x and p.y=b.y",
				defaultCatalogName,
				defaultDBName));
		List<Row> results = TableUtils.collectToList(table);
		assertEquals("[1,a,10,2020,08,31, 2,b,22,2020,08,31]", results.toString());
	}

	@Test
	public void testLookupJoinPartitionedTableWithCreateTime() throws Exception {
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{1, "a", 8})
			.commit("pt_year=2020,pt_mon='month1',pt_day='01'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{1, "a", 10})
			.commit("pt_year=2020,pt_mon='month2',pt_day='02'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{2, "a", 21})
			.commit("pt_year=2020,pt_mon='month1',pt_day='02'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{2, "b", 22})
			.commit("pt_year=2020,pt_mon='month3',pt_day='20'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{3, "c", 22})
			.commit("pt_year=2020,pt_mon='month3',pt_day='20'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{3, "c", 33})
			.commit("pt_year=2017,pt_mon='08',pt_day='31'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{1, "a", 101})
			.commit("pt_year=2017,pt_mon='09',pt_day='01'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{2, "a", 121})
			.commit("pt_year=2019,pt_mon='09',pt_day='01'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{2, "b", 122})
			.commit("pt_year=2019,pt_mon='09',pt_day='01'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{1, "a", 101})
			.commit("pt_year=2020,pt_mon='08',pt_day='01'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{2, "a", 121})
			.commit("pt_year=2020,pt_mon='08',pt_day='01'");
		HiveTestUtils.createTextTableInserter(hiveShell, "mydb", "partition_table_3")
			.addRow(new Object[]{2, "b", 122})
			.commit("pt_year=2020,pt_mon='08',pt_day='01'");

		Table table = tableEnv.sqlQuery(
			String.format(
				"select p.x, p.y, b.z, b.pt_year, b.pt_mon, b.pt_day from %s.%s.probe as p join " +
				" partition_table_3 for system_time as of p.proctime as b on p.x=b.x and p.y=b.y",
				defaultCatalogName,
				defaultDBName));
		List<Row> results = TableUtils.collectToList(table);
		assertEquals("[1,a,101,2020,08,01, 2,b,122,2020,08,01]", results.toString());
	}

	private FileSystemLookupFunction<HiveTablePartition> getLookupFunction(String tableName) throws Exception {
		Optional<TableFactory> opt = tableEnv.getCatalog(tableEnv.getCurrentCatalog()).get().getTableFactory();
		assertTrue(opt.isPresent());
		HiveTableFactory tableFactory = (HiveTableFactory) opt.get();
		ObjectIdentifier tableIdentifier = ObjectIdentifier.of(tableEnv.getCurrentCatalog(), tableEnv.getCurrentDatabase(), tableName);
		CatalogTable catalogTable = (CatalogTable) tableEnv.getCatalog(tableEnv.getCurrentCatalog()).get().getTable(tableIdentifier.toObjectPath());
		ObjectPath path = new ObjectPath(tableEnv.getCurrentDatabase(), tableName);
		HiveLookupTableSource hiveTableSource = (HiveLookupTableSource) tableFactory.createTableSource(
			path,
			catalogTable);
		FileSystemLookupFunction<HiveTablePartition> lookupFunction =
			(FileSystemLookupFunction<HiveTablePartition>) hiveTableSource.getLookupFunction(new String[]{"x"});
		return lookupFunction;
	}
}
