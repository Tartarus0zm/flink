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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.connectors.hive.read.HiveInputFormatPartitionReader;
import org.apache.flink.connectors.hive.read.HivePartitionFetcherContextBase;
import org.apache.flink.connectors.hive.read.HiveTableInputFormat;
import org.apache.flink.connectors.hive.util.HivePartitionUtils;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.hive.client.HiveMetastoreClientFactory;
import org.apache.flink.table.catalog.hive.client.HiveMetastoreClientWrapper;
import org.apache.flink.table.catalog.hive.client.HiveShim;
import org.apache.flink.table.catalog.hive.client.HiveShimLoader;
import org.apache.flink.table.catalog.hive.descriptors.HiveCatalogValidator;
import org.apache.flink.table.catalog.hive.util.HiveReflectionUtils;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.DataFormatConverters;
import org.apache.flink.table.filesystem.FileSystemLookupFunction;
import org.apache.flink.table.filesystem.PartitionFetcher;
import org.apache.flink.table.filesystem.PartitionReader;
import org.apache.flink.table.functions.AsyncTableFunction;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.functions.hive.conversion.HiveInspectors;
import org.apache.flink.table.runtime.types.TypeInfoDataTypeConverter;
import org.apache.flink.table.sources.LimitableTableSource;
import org.apache.flink.table.sources.LookupableTableSource;
import org.apache.flink.table.sources.PartitionableTableSource;
import org.apache.flink.table.sources.ProjectableTableSource;
import org.apache.flink.table.sources.StreamTableSource;
import org.apache.flink.table.sources.TableSource;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.FieldsDataType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.utils.TypeConversions;
import org.apache.flink.table.utils.TableConnectorUtils;
import org.apache.flink.types.Row;
import org.apache.flink.util.Preconditions;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.mapred.JobConf;
import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.table.filesystem.FileSystemOptions.LOOKUP_JOIN_CACHE_TTL;
import static org.apache.flink.table.filesystem.FileSystemOptions.STREAMING_SOURCE_MONITOR_INTERVAL;
import static org.apache.flink.table.filesystem.FileSystemOptions.STREAMING_SOURCE_PARTITION_INCLUDE;

/**
 * Hive Table Source that has lookup ability.
 *
 * <p>Hive Table source has both lookup and continuous read ability, when it acts as continuous read
 * source it does not have the lookup ability but can be a temporal table just like other stream
 * sources. When it acts as bounded table, it has the lookup ability.
 *
 * <p>A common user case is use hive table as dimension table and always lookup the latest partition
 * data, in this case, hive table source is a continuous read source but currently we implements it
 * by LookupFunction. Because currently TableSource can not tell the downstream when the latest
 * partition has been read finished. This is a temporarily workaround and will re-implement in the
 * future.
 */
public class HiveLookupTableSource implements
	StreamTableSource<Row>,
	PartitionableTableSource,
	ProjectableTableSource<Row>,
	LimitableTableSource<Row>,
	LookupableTableSource<Row> {
	private static final Logger LOG = LoggerFactory.getLogger(HiveLookupTableSource.class);
	private static final Duration DEFAULT_LOOKUP_MONITOR_INTERVAL = Duration.ofHours(1L);
	private final Configuration configuration;
	private final JobConf jobConf;
	private final ObjectPath tablePath;
	private final CatalogTable catalogTable;
	protected String hiveVersion;
	protected HiveShim hiveShim;
	protected int[] projectedFields;
	private Duration hiveTableReloadInterval;
	// Remaining partition specs after partition pruning is performed. Null if pruning is not pushed down.
	@Nullable
	private List<Map<String, String>> remainingPartitions = null;
	private final boolean partitionPruned;
	private boolean isLimitPushDown = false;
	private long limit = -1L;

	public HiveLookupTableSource(
		JobConf jobConf,
		ObjectPath tablePath,
		CatalogTable catalogTable) {
		this.jobConf = Preconditions.checkNotNull(jobConf);
		this.tablePath = Preconditions.checkNotNull(tablePath);
		this.catalogTable = Preconditions.checkNotNull(catalogTable);
		this.hiveVersion = Preconditions.checkNotNull(jobConf.get(HiveCatalogValidator.CATALOG_HIVE_VERSION),
			"Hive version is not defined");
		hiveShim = HiveShimLoader.loadHiveShim(hiveVersion);
		partitionPruned = false;
		configuration = new Configuration();
		catalogTable.getProperties().forEach(configuration::setString);
		validateLookupConfigurations();
	}

	private HiveLookupTableSource(
		JobConf jobConf,
		ObjectPath tablePath,
		CatalogTable catalogTable,
		List<Map<String, String>> remainingPartitions,
		String hiveVersion,
		boolean partitionPruned,
		int[] projectedFields,
		boolean isLimitPushDown,
		long limit) {
		this.jobConf = Preconditions.checkNotNull(jobConf);
		this.tablePath = Preconditions.checkNotNull(tablePath);
		this.catalogTable = Preconditions.checkNotNull(catalogTable);
		this.remainingPartitions = remainingPartitions;
		this.hiveVersion = hiveVersion;
		hiveShim = HiveShimLoader.loadHiveShim(hiveVersion);
		this.partitionPruned = partitionPruned;
		this.projectedFields = projectedFields;
		this.isLimitPushDown = isLimitPushDown;
		this.limit = limit;
		configuration = new Configuration();
		catalogTable.getProperties().forEach(configuration::setString);
		validateLookupConfigurations();
	}

	private static List<String> partitionSpecToValues(Map<String, String> spec, List<String> partitionColNames) {
		Preconditions.checkArgument(spec.size() == partitionColNames.size() && spec.keySet().containsAll(partitionColNames),
			"Partition spec (%s) and partition column names (%s) doesn't match", spec, partitionColNames);
		return partitionColNames.stream().map(spec::get).collect(Collectors.toList());
	}

	@Override
	public TableFunction getLookupFunction(String[] keys) {

		final String defaultPartitionName =
			jobConf.get(
				HiveConf.ConfVars.DEFAULTPARTITIONNAME.varname,
				HiveConf.ConfVars.DEFAULTPARTITIONNAME.defaultStrVal);
		PartitionFetcher.Context<HiveTablePartition> fetcherContext =
			new HiveTablePartitionFetcherContext(
				tablePath,
				hiveShim,
				new JobConfWrapper(jobConf),
				catalogTable.getPartitionKeys(),
				((FieldsDataType) getProducedDataType()).getFieldDataTypes().values().toArray(new DataType[]{}),
				((FieldsDataType) getProducedDataType()).getFieldDataTypes().keySet().toArray(new String[]{}),
				configuration,
				defaultPartitionName);

		final PartitionFetcher<HiveTablePartition> partitionFetcher;
		// avoid lambda capture
		final ObjectPath tableFullPath = tablePath;
		if (catalogTable.getPartitionKeys().isEmpty()) {
			// non-partitioned table, the fetcher fetches the partition which represents the given
			// table.
			partitionFetcher =
				context -> {
					List<HiveTablePartition> partValueList = new ArrayList<>();
					partValueList.add(
						context.getPartition(new ArrayList<>())
							.orElseThrow(
								() ->
									new IllegalArgumentException(
										String.format(
											"Fetch partition fail for hive table %s.",
											tableFullPath))));
					return partValueList;
				};
		} else if (onlyIncludeLatestPartition()) {
			// streaming-read partitioned table, the fetcher fetches the latest partition of the
			// given table.
			partitionFetcher =
				context -> {
					List<HiveTablePartition> partValueList = new ArrayList<>();
					List<PartitionFetcher.Context.ComparablePartitionValue>
						comparablePartitionValues =
						context.getComparablePartitionValueList();
					// fetch latest partitions for partitioned table
					if (comparablePartitionValues.size() > 0) {
						// sort in desc order
						comparablePartitionValues.sort(
							(o1, o2) -> o2.getComparator().compareTo(o1.getComparator()));
						PartitionFetcher.Context.ComparablePartitionValue maxPartition =
							comparablePartitionValues.get(0);
						partValueList.add(
							context.getPartition(
								(List<String>) maxPartition.getPartitionValue())
								.orElseThrow(
									() ->
										new IllegalArgumentException(
											String.format(
												"Fetch partition fail for hive table %s.",
												tableFullPath))));
					} else {
						throw new IllegalArgumentException(
							String.format(
								"At least one partition is required when set '%s' to 'latest' in temporal join,"
									+ " but actual partition number is '%s' for hive table %s",
								STREAMING_SOURCE_PARTITION_INCLUDE.key(),
								comparablePartitionValues.size(),
								tableFullPath));
					}
					return partValueList;
				};
		} else {
			// bounded-read partitioned table, the fetcher fetches all partitions of the given
			// filesystem table.
			partitionFetcher =
				context -> {
					List<HiveTablePartition> partValueList = new ArrayList<>();
					List<PartitionFetcher.Context.ComparablePartitionValue>
						comparablePartitionValues =
						context.getComparablePartitionValueList();
					for (PartitionFetcher.Context.ComparablePartitionValue
						comparablePartitionValue : comparablePartitionValues) {
						partValueList.add(
							context.getPartition(
								(List<String>)
									comparablePartitionValue
										.getPartitionValue())
								.orElseThrow(
									() ->
										new IllegalArgumentException(
											String.format(
												"Fetch partition fail for hive table %s.",
												tableFullPath))));
					}
					return partValueList;
				};
		}

		PartitionReader<HiveTablePartition, BaseRow> partitionReader =
			new HiveInputFormatPartitionReader(
				jobConf,
				hiveVersion,
				catalogTable.getSchema().getFieldDataTypes(),
				catalogTable.getSchema().getFieldNames(),
				catalogTable.getPartitionKeys(),
				projectedFields,
				configuration.getBoolean(HiveOptions.TABLE_EXEC_HIVE_FALLBACK_MAPRED_READER));
		RowTypeInfo returnType = (RowTypeInfo) getReturnType();
		List<String> returnFieldNames = Arrays.asList(returnType.getFieldNames());
		int[] keyIndices = Stream.of(keys).mapToInt(returnFieldNames::indexOf).toArray();
		return new FileSystemLookupFunction<>(
			partitionFetcher,
			fetcherContext,
			partitionReader,
			returnType,
			keyIndices,
			hiveTableReloadInterval);
	}

	@Override
	public AsyncTableFunction getAsyncLookupFunction(String[] strings) {
		throw new UnsupportedOperationException("Hive do not support async lookup");
	}

	@Override
	public boolean isAsyncEnabled() {
		return false;
	}

	private void validateLookupConfigurations() {
		String partitionInclude = configuration.get(STREAMING_SOURCE_PARTITION_INCLUDE);
		if (onlyIncludeLatestPartition()) {
			Duration monitorInterval =
				configuration.get(STREAMING_SOURCE_MONITOR_INTERVAL) == null
					? DEFAULT_LOOKUP_MONITOR_INTERVAL
					: configuration.get(STREAMING_SOURCE_MONITOR_INTERVAL);

			if (monitorInterval.toMillis() < DEFAULT_LOOKUP_MONITOR_INTERVAL.toMillis()) {
				LOG.warn(
					String.format(
						"Currently the recommended value of '%s' is at least '%s' when set '%s' to 'latest',"
							+ " but actual is '%s', this may produce big pressure to hive metastore.",
						STREAMING_SOURCE_MONITOR_INTERVAL.key(),
						DEFAULT_LOOKUP_MONITOR_INTERVAL.toMillis(),
						STREAMING_SOURCE_PARTITION_INCLUDE.key(),
						monitorInterval.toMillis()));
			}

			hiveTableReloadInterval = monitorInterval;
		} else {
			hiveTableReloadInterval = configuration.get(LOOKUP_JOIN_CACHE_TTL);
		}
	}

	private boolean onlyIncludeLatestPartition() {
		return catalogTable
			.getProperties()
			.getOrDefault(
				STREAMING_SOURCE_PARTITION_INCLUDE.key(),
				STREAMING_SOURCE_PARTITION_INCLUDE.defaultValue())
			.toLowerCase().equals("latest");
	}

	@Override
	public boolean isLimitPushedDown() {
		return isLimitPushDown;
	}

	@Override
	public TableSource<Row> applyLimit(long limit) {
		return new HiveLookupTableSource(jobConf, tablePath, catalogTable, remainingPartitions, hiveVersion,
			partitionPruned, projectedFields, true, limit);
	}

	@Override
	public List<Map<String, String>> getPartitions() {
		throw new RuntimeException("This method is not expected to be called. " +
			"Please use Catalog API to retrieve all partitions of a table");
	}

	@Override
	public TableSource applyPartitionPruning(List<Map<String, String>> remainingPartitions) {
		if (catalogTable.getPartitionKeys() == null || catalogTable.getPartitionKeys().size() == 0) {
			return this;
		} else {
			return new HiveLookupTableSource(jobConf, tablePath, catalogTable, remainingPartitions, hiveVersion,
				true, projectedFields, isLimitPushDown, limit);
		}
	}

	@Override
	public TableSource<Row> projectFields(int[] fields) {
		return new HiveLookupTableSource(jobConf, tablePath, catalogTable, remainingPartitions, hiveVersion,
			partitionPruned, fields, isLimitPushDown, limit);
	}

	@Override
	public boolean isBounded() {
		return true;
	}

	@Override
	public DataStream<Row> getDataStream(StreamExecutionEnvironment execEnv) {
		List<HiveTablePartition> allHivePartitions = initAllPartitions();

		@SuppressWarnings("unchecked")
		TypeInformation<BaseRow> typeInfo =
			(TypeInformation<BaseRow>) TypeInfoDataTypeConverter.fromDataTypeToTypeInfo(getProducedDataType());
		Configuration conf = GlobalConfiguration.loadConfiguration();
		HiveTableInputFormat inputFormat = getInputFormat(allHivePartitions, conf.getBoolean(HiveOptions.TABLE_EXEC_HIVE_FALLBACK_MAPRED_READER));
		DataStreamSource<BaseRow> source = execEnv.createInput(inputFormat, typeInfo);

		if (conf.getBoolean(HiveOptions.TABLE_EXEC_HIVE_INFER_SOURCE_PARALLELISM)) {
			int max = conf.getInteger(HiveOptions.TABLE_EXEC_HIVE_INFER_SOURCE_PARALLELISM_MAX);
			if (max < 1) {
				throw new IllegalConfigurationException(
					HiveOptions.TABLE_EXEC_HIVE_INFER_SOURCE_PARALLELISM_MAX.key() +
						" cannot be less than 1");
			}

			int splitNum;
			try {
				long nano1 = System.nanoTime();
				splitNum = inputFormat.createInputSplits(0).length;
				long nano2 = System.nanoTime();
				LOG.info(
					"Hive source({}}) createInputSplits use time: {} ms",
					tablePath,
					(nano2 - nano1) / 1_000_000);
			} catch (IOException e) {
				throw new FlinkHiveException(e);
			}
			source.setParallelism(Math.min(Math.max(1, splitNum), max));
		}
		RowTypeInfo returnType = (RowTypeInfo) getReturnType();
		DataFormatConverters.RowConverter converter = (DataFormatConverters.RowConverter)
			DataFormatConverters.getConverterForDataType(TypeConversions.fromLegacyInfoToDataType(returnType));
		return source.map(new MapFunction<BaseRow, Row>() {
			@Override
			public Row map(BaseRow value) throws Exception {
				return converter.toExternal(value);
			}
		}).name(explainSource());
	}

	@VisibleForTesting
	HiveTableInputFormat getInputFormat(List<HiveTablePartition> allHivePartitions, boolean useMapRedReader) {
		return new HiveTableInputFormat(
			jobConf,
			catalogTable.getPartitionKeys(),
			catalogTable.getSchema().getFieldDataTypes(),
			catalogTable.getSchema().getFieldNames(),
			allHivePartitions,
			projectedFields,
			limit,
			hiveVersion,
			useMapRedReader);
	}

	private List<HiveTablePartition> initAllPartitions() {
		List<HiveTablePartition> allHivePartitions = new ArrayList<>();
		// Please note that the following directly accesses Hive metastore, which is only a temporary workaround.
		// Ideally, we need to go thru Catalog API to get all info we need here, which requires some major
		// refactoring. We will postpone this until we merge Blink to Flink.
		try (HiveMetastoreClientWrapper client = HiveMetastoreClientFactory.create(new HiveConf(jobConf, HiveConf.class), hiveVersion)) {
			String dbName = tablePath.getDatabaseName();
			String tableName = tablePath.getObjectName();
			List<String> partitionColNames = catalogTable.getPartitionKeys();
			Table hiveTable = client.getTable(dbName, tableName);
			Properties tableProps = HiveReflectionUtils.getTableMetadata(hiveShim, hiveTable);
			if (partitionColNames != null && partitionColNames.size() > 0) {
				final String defaultPartitionName = jobConf.get(HiveConf.ConfVars.DEFAULTPARTITIONNAME.varname,
					HiveConf.ConfVars.DEFAULTPARTITIONNAME.defaultStrVal);
				List<Partition> partitions = new ArrayList<>();
				if (remainingPartitions != null) {
					for (Map<String, String> spec : remainingPartitions) {
						partitions.add(client.getPartition(dbName, tableName, partitionSpecToValues(spec, partitionColNames)));
					}
				} else {
					partitions.addAll(client.listPartitions(dbName, tableName, (short) -1));
				}
				for (Partition partition : partitions) {
					StorageDescriptor sd = partition.getSd();
					Map<String, Object> partitionColValues = new HashMap<>();
					for (int i = 0; i < partitionColNames.size(); i++) {
						String partitionColName = partitionColNames.get(i);
						String partitionValue = partition.getValues().get(i);
						DataType type = catalogTable.getSchema().getFieldDataType(partitionColName).get();
						Object partitionObject;
						if (defaultPartitionName.equals(partitionValue)) {
							LogicalTypeRoot typeRoot = type.getLogicalType().getTypeRoot();
							// while this is inline with Hive, seems it should be null for string columns as well
							partitionObject = typeRoot == LogicalTypeRoot.CHAR || typeRoot == LogicalTypeRoot.VARCHAR ? defaultPartitionName : null;
						} else {
							partitionObject = restorePartitionValueFromFromType(partitionValue, type);
						}
						partitionColValues.put(partitionColName, partitionObject);
					}
					HiveTablePartition hiveTablePartition = new HiveTablePartition(sd, partitionColValues, tableProps);
					allHivePartitions.add(hiveTablePartition);
				}
			} else {
				allHivePartitions.add(new HiveTablePartition(client.getTable(dbName, tableName).getSd(), tableProps));
			}
		} catch (TException e) {
			throw new FlinkHiveException("Failed to collect all partitions from hive metaStore", e);
		}
		return allHivePartitions;
	}

	private Object restorePartitionValueFromFromType(String valStr, DataType type) {
		LogicalTypeRoot typeRoot = type.getLogicalType().getTypeRoot();
		//note: it's not a complete list ofr partition key types that Hive support, we may need add more later.
		switch (typeRoot) {
			case CHAR:
			case VARCHAR:
				return valStr;
			case BOOLEAN:
				return Boolean.parseBoolean(valStr);
			case TINYINT:
				return Integer.valueOf(valStr).byteValue();
			case SMALLINT:
				return Short.valueOf(valStr);
			case INTEGER:
				return Integer.valueOf(valStr);
			case BIGINT:
				return Long.valueOf(valStr);
			case FLOAT:
				return Float.valueOf(valStr);
			case DOUBLE:
				return Double.valueOf(valStr);
			case DATE:
				return HiveInspectors.toFlinkObject(
					HiveInspectors.getObjectInspector(type),
					hiveShim.toHiveDate(Date.valueOf(valStr)),
					hiveShim);
			case TIMESTAMP_WITHOUT_TIME_ZONE:
				return HiveInspectors.toFlinkObject(
					HiveInspectors.getObjectInspector(type),
					hiveShim.toHiveTimestamp(Timestamp.valueOf(valStr)),
					hiveShim);
			default:
				break;
		}
		throw new FlinkHiveException(
			new IllegalArgumentException(String.format("Can not convert %s to type %s for partition value", valStr, type)));
	}

	@Override
	public TypeInformation<Row> getReturnType() {
		TableSchema fullSchema = getTableSchema();
		if (projectedFields == null) {
			return fullSchema.toRowType();
		} else {
			String[] fullNames = fullSchema.getFieldNames();
			DataType[] fullTypes = fullSchema.getFieldDataTypes();
			return TableSchema.builder().fields(
				Arrays.stream(projectedFields).mapToObj(i -> fullNames[i]).toArray(String[]::new),
				Arrays.stream(projectedFields).mapToObj(i -> fullTypes[i]).toArray(DataType[]::new))
				.build().toRowType();
		}
	}

	@Override
	public TableSchema getTableSchema() {
		return catalogTable.getSchema();
	}

	@Override
	public String explainSource() {
		String explain = String.format(" TablePath: %s, PartitionPruned: %s, PartitionNums: %d",
			tablePath.getFullName(), partitionPruned, null == remainingPartitions ? null : remainingPartitions.size());
		if (projectedFields != null) {
			explain += ", ProjectedFields: " + Arrays.toString(projectedFields);
		}
		if (isLimitPushDown) {
			explain += String.format(", LimitPushDown %s, Limit %d", isLimitPushDown, limit);
		}
		return TableConnectorUtils.generateRuntimeName(getClass(), getTableSchema().getFieldNames()) + explain;
	}

	/**
	 * PartitionFetcher.Context for {@link HiveTablePartition}.
	 */
	static class HiveTablePartitionFetcherContext
		extends HivePartitionFetcherContextBase<HiveTablePartition> {

		private static final long serialVersionUID = 1L;

		public HiveTablePartitionFetcherContext(
			ObjectPath tablePath,
			HiveShim hiveShim,
			JobConfWrapper confWrapper,
			List<String> partitionKeys,
			DataType[] fieldTypes,
			String[] fieldNames,
			Configuration configuration,
			String defaultPartitionName) {
			super(
				tablePath,
				hiveShim,
				confWrapper,
				partitionKeys,
				fieldTypes,
				fieldNames,
				configuration,
				defaultPartitionName);
		}

		@Override
		public Optional<HiveTablePartition> getPartition(List<String> partValues) throws Exception {
			Preconditions.checkArgument(
				partitionKeys.size() == partValues.size(),
				String.format(
					"The partition keys length should equal to partition values length, "
						+ "but partition keys length is %s and partition values length is %s",
					partitionKeys.size(), partValues.size()));
			if (partitionKeys.isEmpty()) {
				// get partition that represents the non-partitioned table.
				return Optional.of(new HiveTablePartition(tableSd, tableProps));
			} else {
				try {
					Partition partition =
						metaStoreClient.getPartition(
							tablePath.getDatabaseName(),
							tablePath.getObjectName(),
							partValues);
					HiveTablePartition hiveTablePartition =
						HivePartitionUtils.toHiveTablePartition(
							partitionKeys, tableProps, partition);
					return Optional.of(hiveTablePartition);
				} catch (NoSuchObjectException e) {
					return Optional.empty();
				}
			}
		}
	}
}
