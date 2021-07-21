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

package org.apache.flink.table.filesystem;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.table.dataformat.BaseRow;
import org.apache.flink.table.dataformat.DataFormatConverters;
import org.apache.flink.table.dataformat.GenericRow;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.types.utils.TypeConversions;
import org.apache.flink.types.Row;
import org.apache.flink.util.FlinkRuntimeException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Lookup function for filesystem connector tables.
 *
 * <p>The hive connector and filesystem connector share read/write files code. Currently, this
 * function only used in hive connector.
 */
public class FileSystemLookupFunction<P> extends TableFunction<Row> {

	private static final Logger LOG = LoggerFactory.getLogger(FileSystemLookupFunction.class);

	// the max number of retries before throwing exception, in case of failure to load the table
	// into cache
	private static final int MAX_RETRIES = 3;
	// interval between retries
	private static final Duration RETRY_INTERVAL = Duration.ofSeconds(10);

	private final PartitionFetcher<P> partitionFetcher;
	private final PartitionFetcher.Context<P> fetcherContext;
	private final PartitionReader<P, BaseRow> partitionReader;
	private final int[] lookupKeys;
	private final Duration reloadInterval;
	private final RowTypeInfo rowType;

	// cache for lookup data
	private transient Map<Row, List<Row>> cache;
	// timestamp when cache expires
	private transient long nextLoadTime;

	private transient DataFormatConverters.RowConverter converter;

	public FileSystemLookupFunction(
		PartitionFetcher<P> partitionFetcher,
		PartitionFetcher.Context<P> fetcherContext,
		PartitionReader<P, BaseRow> partitionReader,
		RowTypeInfo rowType,
		int[] lookupKeys,
		Duration reloadInterval) {
		this.fetcherContext = fetcherContext;
		this.partitionFetcher = partitionFetcher;
		this.partitionReader = partitionReader;
		this.rowType = rowType;
		this.lookupKeys = lookupKeys;
		this.reloadInterval = reloadInterval;
	}

	@Override
	public void open(FunctionContext context) throws Exception {
		super.open(context);
		cache = new HashMap<>();
		nextLoadTime = -1L;
		fetcherContext.open();
		this.converter = (DataFormatConverters.RowConverter)
			DataFormatConverters.getConverterForDataType(TypeConversions.fromLegacyInfoToDataType(rowType));
	}

	@Override
	public TypeInformation<Row> getResultType() {
		return rowType;
	}

	public void eval(Object... values) {
		checkCacheReload();
		Row lookupKey = Row.of(values);
		List<Row> matchedRows = cache.get(lookupKey);
		if (matchedRows != null) {
			for (Row matchedRow : matchedRows) {
				collect(matchedRow);
			}
		}
	}

	private void checkCacheReload() {
		if (nextLoadTime > System.currentTimeMillis()) {
			return;
		}
		if (nextLoadTime > 0) {
			LOG.info(
				"Lookup join cache has expired after {} minute(s), reloading",
				reloadInterval.toMinutes());
		} else {
			LOG.info("Populating lookup join cache");
		}
		int numRetry = 0;
		while (true) {
			cache.clear();
			try {
				long count = 0;
				BaseRow reuse = new GenericRow(rowType.getArity());
				partitionReader.open(partitionFetcher.fetch(fetcherContext));
				BaseRow baseRow;
				while ((baseRow = partitionReader.read(reuse)) != null) {
					count++;
					Row row = converter.toExternal(baseRow);
					Row key = extractLookupKey(row);
					List<Row> rows = cache.computeIfAbsent(key, k -> new ArrayList<>());
					rows.add(Row.copy(row));
				}
				partitionReader.close();
				nextLoadTime = System.currentTimeMillis() + reloadInterval.toMillis();
				LOG.info("Loaded {} row(s) into lookup join cache", count);
				return;
			} catch (Exception e) {
				if (numRetry >= MAX_RETRIES) {
					throw new FlinkRuntimeException(
						String.format(
							"Failed to load table into cache after %d retries", numRetry),
						e);
				}
				numRetry++;
				long toSleep = numRetry * RETRY_INTERVAL.toMillis();
				LOG.warn(
					String.format(
						"Failed to load table into cache, will retry in %d seconds",
						toSleep / 1000),
					e);
				try {
					Thread.sleep(toSleep);
				} catch (InterruptedException ex) {
					LOG.warn("Interrupted while waiting to retry failed cache load, aborting");
					throw new FlinkRuntimeException(ex);
				}
			}
		}
	}

	private Row extractLookupKey(Row row) {
		Row key = new Row(lookupKeys.length);
		for (int i = 0; i < lookupKeys.length; i++) {
			key.setField(i, row.getField(lookupKeys[i]));
		}
		return key;
	}

	@Override
	public void close() throws Exception {
		this.fetcherContext.close();
	}

	@VisibleForTesting
	public Duration getReloadInterval() {
		return reloadInterval;
	}

	@VisibleForTesting
	public PartitionFetcher<P> getPartitionFetcher() {
		return partitionFetcher;
	}

	@VisibleForTesting
	public PartitionFetcher.Context<P> getFetcherContext() {
		return fetcherContext;
	}

	@VisibleForTesting
	public PartitionReader<P, BaseRow> getPartitionReader() {
		return partitionReader;
	}
}
