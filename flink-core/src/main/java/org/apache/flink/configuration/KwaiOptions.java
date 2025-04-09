/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.configuration;

import static org.apache.flink.configuration.ConfigOptions.key;

/** Kwai Custom Options. */
public class KwaiOptions {

	public static final ConfigOption<Long> KWAI_WATERMARK_TIMEOUT =
		key("kwai.watermark.timeout")
			.longType()
			.defaultValue(-1L)
			.withDescription("After the timeout(ms), Watermark starts to advance automatically.");

	public static final ConfigOption<Boolean> KWAI_ADAPTIVE_PARTITIONER_ENABLED =
		key("kwai.adaptive.partitioner.enabled")
			.booleanType()
			.defaultValue(false)
			.withDescription("When it is Rebalance/Rescale policy, " +
				"whether to choose the channel with the least amount of data to write out data.");

	public static final ConfigOption<Boolean> KWAI_AUTO_RESCALE_PARTITIONER_ENABLED =
		key("kwai.flink.auto.rescale.partitioner.enable")
			.booleanType()
			.defaultValue(false)
			.withDescription("Parallelism of upstream and downstream operators is multiplicative, " +
				"whether to use rescale instead of rebalance partitioner.");

	public static final ConfigOption<Boolean> KWAI_ROCKSDB_LOCAL_DIR_UNDER_CONTAINER =
		key("kwai.rocksdb.local.dir.under.container")
			.booleanType()
			.defaultValue(true)
			.withDescription("Store the sst file of rocksdb under yarn container dir, " +
				"then it will be clean after container finish.");

	public static final ConfigOption<String> KWAI_TEMP_DIR =
		key("kwai.tmp.dirs")
			.stringType()
			.defaultValue("/tmp")
			.withDescription("The tmp dir of internal instead of java.io.tmpdir");
}
