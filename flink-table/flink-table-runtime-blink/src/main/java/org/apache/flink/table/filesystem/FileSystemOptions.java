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

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.description.Description;

import java.time.Duration;

import static org.apache.flink.configuration.ConfigOptions.key;
import static org.apache.flink.configuration.description.TextElement.text;

/** This class holds configuration constants used by filesystem(Including hive) connector. */
public class FileSystemOptions {
	public static final ConfigOption<String> STREAMING_SOURCE_PARTITION_INCLUDE =
		key("streaming-source.partition.include")
			.stringType()
			.defaultValue("all")
			.withDescription(
				Description.builder()
					.text(
						"Option to set the partitions to read, supported values are")
					.list(
						text("all (read all partitions)"),
						text(
							"latest (read latest partition in order of 'streaming-source.partition.order', this only works when a streaming Hive source table is used as a temporal table)"))
					.build());

	public static final ConfigOption<Duration> STREAMING_SOURCE_MONITOR_INTERVAL =
		key("streaming-source.monitor-interval")
			.durationType()
			.noDefaultValue()
			.withDescription("Time interval for consecutively monitoring partition/file.");

	public static final ConfigOption<String> STREAMING_SOURCE_PARTITION_ORDER =
		key("streaming-source.partition-order")
			.stringType()
			.defaultValue("partition-name")
			.withDeprecatedKeys("streaming-source.consume-order")
			.withDescription(
				Description.builder()
					.text(
						"The partition order of the streaming source, supported values are")
					.list(
						text(
							"create-time (compares partition/file creation time, which is not the partition creation time in the Hive metastore, "
								+ "but the folder/file modification time in the filesystem; e.g., adding a new file into "
								+ "the folder may affect how the data is consumed)"),
						text(
							"partition-time (compares the time extracted from the partition name)"),
						text(
							"partition-name (compares partition names lexicographically)"))
					.text(
						"This is a synonym for the deprecated 'streaming-source.consume-order' option.")
					.build());

	public static final ConfigOption<String> PARTITION_TIME_EXTRACTOR_KIND =
		key("partition.time-extractor.kind")
			.stringType()
			.defaultValue("default")
			.withDescription(
				"Time extractor to extract time from partition values. "
					+ "This can either be 'default' or a custom extractor class. "
					+ "For 'default', you can configure a timestamp pattern.");

	public static final ConfigOption<String> PARTITION_TIME_EXTRACTOR_CLASS =
		key("partition.time-extractor.class")
			.stringType()
			.noDefaultValue()
			.withDescription(
				"The extractor class for implement PartitionTimeExtractor interface.");

	public static final ConfigOption<String> PARTITION_TIME_EXTRACTOR_TIMESTAMP_PATTERN =
		key("partition.time-extractor.timestamp-pattern")
			.stringType()
			.noDefaultValue()
			.withDescription(
				Description.builder()
					.text(
						"When 'partition.time-extractor.kind' is set to 'default', "
							+ "you can specify a pattern to get a timestamp from partitions.")
					.list(
						text(
							"By default, a format of 'yyyy-mm-dd hh:mm:ss' is read from the first field."),
						text(
							"If the timestamp in the partition is a single field called 'dt', you can use '$dt'."),
						text(
							"If it is spread across multiple fields for year, month, day, and hour, you can use '$year-$month-$day $hour:00:00'."),
						text(
							"If the timestamp is in fields dt and hour, you can use '$dt $hour:00:00'."))
					.build());

	public static final ConfigOption<Duration> LOOKUP_JOIN_CACHE_TTL =
		key("lookup.join.cache.ttl")
			.durationType()
			.defaultValue(Duration.ofMinutes(60))
			.withDescription(
				"The cache TTL (e.g. 10min) for the build table in lookup join.");
}
