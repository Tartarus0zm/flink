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

package org.apache.flink.contrib.streaming.state;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.util.Preconditions;

import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.CompactionOptionsUniversal;
import org.rocksdb.CompactionStyle;
import org.rocksdb.DBOptions;
import org.rocksdb.InfoLogLevel;
import org.rocksdb.PlainTableConfig;
import org.rocksdb.TableFormatConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;

import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.BLOCK_CACHE_INDEX;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.BLOCK_CACHE_SIZE;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.BLOCK_SIZE;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.COMPACTION_STYLE;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.LEVEL0_FILE_NUM_COMPACTION_TRIGGER;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MAX;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MIN;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.LEVEL0_SLOWDOWN_WRITES_TRIGGER;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.LEVEL0_STOP_WRITES_TRIGGER;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.LOG_LEVEL;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.MAX_BACKGROUND_THREADS;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.MAX_BYTES_LEVEL_MULTIPLIER;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.MAX_COMPACTION_BYTES;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.MAX_OPEN_FILES;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.MAX_SIZE_LEVEL_BASE;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.MAX_WRITE_BUFFER_NUMBER;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.METADATA_BLOCK_SIZE;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.MIN_WRITE_BUFFER_NUMBER_TO_MERGE;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.TARGET_FILE_SIZE_BASE;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.TARGET_FILE_SIZE_MULTIPLIER;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.UNIVERSAL_MERGE_WINDOW_MAX;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.UNIVERSAL_MERGE_WINDOW_MIN;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.UNIVERSAL_SIZE_RATIO;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.USE_DYNAMIC_LEVEL_SIZE;
import static org.apache.flink.contrib.streaming.state.RocksDBConfigurableOptions.WRITE_BUFFER_SIZE;

/**
 * An implementation of {@link ConfigurableRocksDBOptionsFactory} using options provided by {@link RocksDBConfigurableOptions}.
 * It acts as the default options factory within {@link RocksDBStateBackend} if the user did not define a {@link RocksDBOptionsFactory}.
 */
public class DefaultConfigurableOptionsFactory implements ConfigurableRocksDBOptionsFactory {

	private static final long serialVersionUID = 1L;

	private final Map<String, String> configuredOptions = new HashMap<>();

	private static final Logger LOG = LoggerFactory.getLogger(DefaultConfigurableOptionsFactory.class);

	@Override
	public DBOptions createDBOptions(DBOptions currentOptions, Collection<AutoCloseable> handlesToClose) {
		if (isOptionConfigured(MAX_BACKGROUND_THREADS)) {
			currentOptions.setIncreaseParallelism(getMaxBackgroundThreads());
		}

		if (isOptionConfigured(MAX_OPEN_FILES)) {
			currentOptions.setMaxOpenFiles(getMaxOpenFiles());
		}

		if (isOptionConfigured(LOG_LEVEL)) {
			currentOptions.setInfoLogLevel(getLogLevel());
		}

		return currentOptions;
	}

	@Override
	public ColumnFamilyOptions createColumnOptions(ColumnFamilyOptions currentOptions, Collection<AutoCloseable> handlesToClose) {
		if (isOptionConfigured(COMPACTION_STYLE)) {
			currentOptions.setCompactionStyle(getCompactionStyle());
		}

		if (isOptionConfigured(COMPACTION_STYLE) && getCompactionStyle().equals(CompactionStyle.UNIVERSAL)) {
			CompactionOptionsUniversal universal = new CompactionOptionsUniversal();
			boolean haveConfigForUniversalCompaction = false;
			if (isOptionConfigured(UNIVERSAL_SIZE_RATIO)) {
				universal.setSizeRatio(getUniversalSizeRatio());
				haveConfigForUniversalCompaction = true;
			}

			if (isOptionConfigured(UNIVERSAL_MERGE_WINDOW_MIN)) {
				universal.setMinMergeWidth(getUniversalMergeWindowMin());
				haveConfigForUniversalCompaction = true;
			}

			if (isOptionConfigured(UNIVERSAL_MERGE_WINDOW_MAX)) {
				universal.setMaxMergeWidth(getUniversalMergeWindowMax());
				haveConfigForUniversalCompaction = true;
			}

			if (haveConfigForUniversalCompaction) {
				currentOptions.setCompactionOptionsUniversal(universal);
			}
		}

		if (isOptionConfigured(USE_DYNAMIC_LEVEL_SIZE)) {
			currentOptions.setLevelCompactionDynamicLevelBytes(getUseDynamicLevelSize());
		}

		if (isOptionConfigured(TARGET_FILE_SIZE_BASE)) {
			currentOptions.setTargetFileSizeBase(getTargetFileSizeBase());
		}

		if (isOptionConfigured(MAX_SIZE_LEVEL_BASE)) {
			currentOptions.setMaxBytesForLevelBase(getMaxSizeLevelBase());
		}

		if (isOptionConfigured(WRITE_BUFFER_SIZE)) {
			currentOptions.setWriteBufferSize(getWriteBufferSize());
		}

		if (isOptionConfigured(MAX_WRITE_BUFFER_NUMBER)) {
			currentOptions.setMaxWriteBufferNumber(getMaxWriteBufferNumber());
		}

		if (isOptionConfigured(MIN_WRITE_BUFFER_NUMBER_TO_MERGE)) {
			currentOptions.setMinWriteBufferNumberToMerge(getMinWriteBufferNumberToMerge());
		}

		//check write buffer params to avoid rocksdb bug
		int maxWriteBufferNumber = currentOptions.maxWriteBufferNumber();
		int minWriteBufferNumberToMerge = currentOptions.minWriteBufferNumberToMerge();
		CompactionStyle compactionStyle = currentOptions.compactionStyle();
		if (CompactionStyle.UNIVERSAL.equals(compactionStyle) &&
			maxWriteBufferNumber > 3 &&
			maxWriteBufferNumber == minWriteBufferNumberToMerge + 1) {
			throw new IllegalArgumentException(
				String.format("When using universal's compaction style and the value of [%s] > 3"
						+ ", please make sure the value of [%s] <= the value of [%s] - 2. ",
					MAX_WRITE_BUFFER_NUMBER.key(), MIN_WRITE_BUFFER_NUMBER_TO_MERGE.key(), MAX_WRITE_BUFFER_NUMBER.key()));
		}

		if (isOptionConfigured(LEVEL0_FILE_NUM_COMPACTION_TRIGGER)) {
			currentOptions.setLevel0FileNumCompactionTrigger(getLevel0FileNumTriggerCompaction());
		} else if (isOptionConfigured(LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MAX) &&
			isOptionConfigured(LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MIN)) {
			int l0FileNumMax = getLevel0FileNumTriggerCompactionMax();
			int l0FileNumMin = getLevel0FileNumTriggerCompactionMin();
			Preconditions.checkArgument(l0FileNumMax >= l0FileNumMin,
				"{} must >= {}, {} is {}, {} is {}.",
				LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MAX.key(),
				LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MIN.key(),
				LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MAX.key(), l0FileNumMax,
				LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MIN.key(), l0FileNumMin);

			int l0FileNumTriggerCompaction = l0FileNumMin +
				new Random().nextInt(l0FileNumMax - l0FileNumMin + 1);
			LOG.info("l0FileNumTriggerCompaction is : {}", l0FileNumTriggerCompaction);
			currentOptions.setLevel0FileNumCompactionTrigger(l0FileNumTriggerCompaction);
		}

		if (isOptionConfigured(LEVEL0_SLOWDOWN_WRITES_TRIGGER)) {
			currentOptions.setLevel0SlowdownWritesTrigger(getLevel0FileNumTriggerSlowDown());
		}

		if (isOptionConfigured(LEVEL0_STOP_WRITES_TRIGGER)) {
			currentOptions.setLevel0StopWritesTrigger(getLevel0FileNumTriggerStop());
		}

		if (isOptionConfigured(TARGET_FILE_SIZE_MULTIPLIER)) {
			currentOptions.setTargetFileSizeMultiplier(getTargetFileSizeMultiplier());
		}

		if (isOptionConfigured(MAX_BYTES_LEVEL_MULTIPLIER)) {
			currentOptions.setMaxBytesForLevelMultiplier(getMaxBytesLevelMultiplier());
		}

		if (isOptionConfigured(MAX_COMPACTION_BYTES)) {
			currentOptions.setMaxCompactionBytes(getMaxCompactionBytes());
		}

		TableFormatConfig tableFormatConfig = currentOptions.tableFormatConfig();

		BlockBasedTableConfig blockBasedTableConfig;
		if (tableFormatConfig == null) {
			blockBasedTableConfig = new BlockBasedTableConfig();
		} else {
			if (tableFormatConfig instanceof PlainTableConfig) {
				// if the table format config is PlainTableConfig, we just return current column-family options
				return currentOptions;
			} else {
				blockBasedTableConfig = (BlockBasedTableConfig) tableFormatConfig;
			}
		}

		if (isOptionConfigured(BLOCK_SIZE)) {
			blockBasedTableConfig.setBlockSize(getBlockSize());
		}

		if (isOptionConfigured(METADATA_BLOCK_SIZE)) {
			blockBasedTableConfig.setMetadataBlockSize(getMetadataBlockSize());
		}

		if (isOptionConfigured(BLOCK_CACHE_SIZE)) {
			blockBasedTableConfig.setBlockCacheSize(getBlockCacheSize());
		}

		if (!isOptionConfigured(BLOCK_CACHE_INDEX) || isBlockCacheIndexEnabled()) {
			blockBasedTableConfig.setCacheIndexAndFilterBlocks(true)
				.setCacheIndexAndFilterBlocksWithHighPriority(true)
				.setPinL0FilterAndIndexBlocksInCache(true);
		}

		return currentOptions.setTableFormatConfig(blockBasedTableConfig);
	}

	public Map<String, String> getConfiguredOptions() {
		return new HashMap<>(configuredOptions);
	}

	private boolean isOptionConfigured(ConfigOption<?> configOption) {
		return configuredOptions.containsKey(configOption.key());
	}

	//--------------------------------------------------------------------------
	// Maximum number of concurrent background flush and compaction threads
	//--------------------------------------------------------------------------

	private int getMaxBackgroundThreads() {
		return Integer.parseInt(getInternal(MAX_BACKGROUND_THREADS.key()));
	}

	public DefaultConfigurableOptionsFactory setMaxBackgroundThreads(int totalThreadCount) {
		Preconditions.checkArgument(totalThreadCount > 0);
		configuredOptions.put(MAX_BACKGROUND_THREADS.key(), String.valueOf(totalThreadCount));
		return this;
	}

	//--------------------------------------------------------------------------
	// Maximum number of open files
	//--------------------------------------------------------------------------

	private int getMaxOpenFiles() {
		return Integer.parseInt(getInternal(MAX_OPEN_FILES.key()));
	}

	public DefaultConfigurableOptionsFactory setMaxOpenFiles(int maxOpenFiles) {
		configuredOptions.put(MAX_OPEN_FILES.key(), String.valueOf(maxOpenFiles));
		return this;
	}

	//--------------------------------------------------------------------------
	// The log level for DB.
	//--------------------------------------------------------------------------

	private InfoLogLevel getLogLevel() {
		return InfoLogLevel.valueOf(getInternal(LOG_LEVEL.key()).toUpperCase());
	}

	public DefaultConfigurableOptionsFactory setLogLevel(InfoLogLevel logLevel) {
		setInternal(LOG_LEVEL.key(), logLevel.name());
		return this;
	}

	//--------------------------------------------------------------------------
	// The style of compaction for DB.
	//--------------------------------------------------------------------------

	private CompactionStyle getCompactionStyle() {
		return CompactionStyle.valueOf(getInternal(COMPACTION_STYLE.key()).toUpperCase());
	}

	public DefaultConfigurableOptionsFactory setCompactionStyle(CompactionStyle compactionStyle) {
		setInternal(COMPACTION_STYLE.key(), compactionStyle.name());
		return this;
	}

	//--------------------------------------------------------------------------
	// Whether to configure RocksDB to pick target size of each level dynamically.
	//--------------------------------------------------------------------------

	private boolean getUseDynamicLevelSize() {
		return getInternal(USE_DYNAMIC_LEVEL_SIZE.key()).compareToIgnoreCase("false") != 0;
	}

	public DefaultConfigurableOptionsFactory setUseDynamicLevelSize(boolean value) {
		configuredOptions.put(USE_DYNAMIC_LEVEL_SIZE.key(), value ? "true" : "false");
		return this;
	}

	//--------------------------------------------------------------------------
	// The target file size for compaction, i.e., the per-file size for level-1
	//--------------------------------------------------------------------------

	private long getTargetFileSizeBase() {
		return MemorySize.parseBytes(getInternal(TARGET_FILE_SIZE_BASE.key()));
	}

	public DefaultConfigurableOptionsFactory setTargetFileSizeBase(String targetFileSizeBase) {
		Preconditions.checkArgument(MemorySize.parseBytes(targetFileSizeBase) > 0,
			"Invalid configuration " + targetFileSizeBase + " for target file size base.");
		setInternal(TARGET_FILE_SIZE_BASE.key(), targetFileSizeBase);
		return this;
	}


	//--------------------------------------------------------------------------
	// Maximum total data size for a level, i.e., the max total size for level-1
	//--------------------------------------------------------------------------

	private long getMaxSizeLevelBase() {
		return MemorySize.parseBytes(getInternal(MAX_SIZE_LEVEL_BASE.key()));
	}

	public DefaultConfigurableOptionsFactory setMaxSizeLevelBase(String maxSizeLevelBase) {
		Preconditions.checkArgument(MemorySize.parseBytes(maxSizeLevelBase) > 0,
			"Invalid configuration " + maxSizeLevelBase + " for max size of level base.");
		setInternal(MAX_SIZE_LEVEL_BASE.key(), maxSizeLevelBase);
		return this;
	}

	//--------------------------------------------------------------------------
	// Amount of data to build up in memory (backed by an unsorted log on disk)
	// before converting to a sorted on-disk file. Larger values increase
	// performance, especially during bulk loads.
	//--------------------------------------------------------------------------

	private long getWriteBufferSize() {
		return MemorySize.parseBytes(getInternal(WRITE_BUFFER_SIZE.key()));
	}

	public DefaultConfigurableOptionsFactory setWriteBufferSize(String writeBufferSize) {
		Preconditions.checkArgument(MemorySize.parseBytes(writeBufferSize) > 0,
			"Invalid configuration " + writeBufferSize + " for write-buffer size.");

		setInternal(WRITE_BUFFER_SIZE.key(), writeBufferSize);
		return this;
	}

	//--------------------------------------------------------------------------
	// The maximum number of write buffers that are built up in memory.
	//--------------------------------------------------------------------------

	private int getMaxWriteBufferNumber() {
		return Integer.parseInt(getInternal(MAX_WRITE_BUFFER_NUMBER.key()));
	}

	public DefaultConfigurableOptionsFactory setMaxWriteBufferNumber(int writeBufferNumber) {
		Preconditions.checkArgument(writeBufferNumber > 0,
			"Invalid configuration " + writeBufferNumber + " for max write-buffer number.");
		setInternal(MAX_WRITE_BUFFER_NUMBER.key(), Integer.toString(writeBufferNumber));
		return this;
	}

	//--------------------------------------------------------------------------
	// The minimum number that will be merged together before writing to storage
	//--------------------------------------------------------------------------

	private int getMinWriteBufferNumberToMerge() {
		return Integer.parseInt(getInternal(MIN_WRITE_BUFFER_NUMBER_TO_MERGE.key()));
	}

	public DefaultConfigurableOptionsFactory setMinWriteBufferNumberToMerge(int writeBufferNumber) {
		Preconditions.checkArgument(writeBufferNumber > 0,
			"Invalid configuration " + writeBufferNumber + " for min write-buffer number to merge.");
		setInternal(MIN_WRITE_BUFFER_NUMBER_TO_MERGE.key(), Integer.toString(writeBufferNumber));
		return this;
	}

	//--------------------------------------------------------------------------
	// Approximate size of user data packed per block. Note that the block size
	// specified here corresponds to uncompressed data. The actual size of the
	// unit read from disk may be smaller if compression is enabled
	//--------------------------------------------------------------------------

	private long getBlockSize() {
		return MemorySize.parseBytes(getInternal(BLOCK_SIZE.key()));
	}

	public DefaultConfigurableOptionsFactory setBlockSize(String blockSize) {
		Preconditions.checkArgument(MemorySize.parseBytes(blockSize) > 0,
			"Invalid configuration " + blockSize + " for block size.");
		setInternal(BLOCK_SIZE.key(), blockSize);
		return this;
	}

	//--------------------------------------------------------------------------
	// Approximate size of partitioned metadata packed per block.
	// Currently applied to indexes block when partitioned index/filters option is enabled.
	//--------------------------------------------------------------------------

	private long getMetadataBlockSize() {
		return MemorySize.parseBytes(getInternal(METADATA_BLOCK_SIZE.key()));
	}

	public DefaultConfigurableOptionsFactory setMetadataBlockSize(String metadataBlockSize) {
		Preconditions.checkArgument(MemorySize.parseBytes(metadataBlockSize) > 0,
			"Invalid configuration " + metadataBlockSize + " for metadata block size.");
		setInternal(METADATA_BLOCK_SIZE.key(), metadataBlockSize);
		return this;
	}


	//--------------------------------------------------------------------------
	// The amount of the cache for data blocks in RocksDB
	//--------------------------------------------------------------------------

	private long getBlockCacheSize() {
		return MemorySize.parseBytes(getInternal(BLOCK_CACHE_SIZE.key()));
	}

	public DefaultConfigurableOptionsFactory setBlockCacheSize(String blockCacheSize) {
		Preconditions.checkArgument(MemorySize.parseBytes(blockCacheSize) > 0,
			"Invalid configuration " + blockCacheSize + " for block cache size.");
		setInternal(BLOCK_CACHE_SIZE.key(), blockCacheSize);

		return this;
	}

	//--------------------------------------------------------------------------
	// Whether the index and filter blocks should be put in block cache.
	//--------------------------------------------------------------------------

	private boolean isBlockCacheIndexEnabled() {
		return getInternal(BLOCK_CACHE_INDEX.key()).compareToIgnoreCase("false") != 0;
	}

	public DefaultConfigurableOptionsFactory setBlockCacheIndex(boolean value) {
		configuredOptions.put(BLOCK_CACHE_INDEX.key(), value ? "true" : "false");
		return this;
	}

	// Level0 file number to trigger compaction
	//--------------------------------------------------------------------------

	private int getLevel0FileNumTriggerCompaction() {
		return Integer.parseInt(getInternal(LEVEL0_FILE_NUM_COMPACTION_TRIGGER.key()));
	}

	public DefaultConfigurableOptionsFactory setLevel0FileNumCompactionTrigger(int level0FileNumCompactionTrigger) {
		Preconditions.checkState(level0FileNumCompactionTrigger > 0,
			"Invalid configuration " + level0FileNumCompactionTrigger + " for level0 file number to " +
				"trigger compaction.");
		setInternal(LEVEL0_FILE_NUM_COMPACTION_TRIGGER.key(), String.valueOf(level0FileNumCompactionTrigger));

		return this;
	}

	//--------------------------------------------------------------------------
	// Level0 file number max to trigger compaction
	//--------------------------------------------------------------------------

	private int getLevel0FileNumTriggerCompactionMax() {
		return Integer.parseInt(getInternal(LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MAX.key()));
	}

	public DefaultConfigurableOptionsFactory setLevel0FileNumCompactionTriggerMax(int level0FileNumCompactionTriggerMax) {
		Preconditions.checkState(level0FileNumCompactionTriggerMax > 0,
			"Invalid configuration " + level0FileNumCompactionTriggerMax + " for level0 file number max to " +
				"trigger compaction.");
		setInternal(LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MAX.key(), String.valueOf(level0FileNumCompactionTriggerMax));

		return this;
	}

	//--------------------------------------------------------------------------
	// Level0 file number min to trigger compaction
	//--------------------------------------------------------------------------

	private int getLevel0FileNumTriggerCompactionMin() {
		return Integer.parseInt(getInternal(LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MIN.key()));
	}

	public DefaultConfigurableOptionsFactory setLevel0FileNumCompactionTriggerMin(int level0FileNumCompactionTriggerMin) {
		Preconditions.checkState(level0FileNumCompactionTriggerMin > 0,
			"Invalid configuration " + level0FileNumCompactionTriggerMin + " for level0 file number max to " +
				"trigger compaction.");
		setInternal(LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MIN.key(), String.valueOf(level0FileNumCompactionTriggerMin));

		return this;
	}

	//--------------------------------------------------------------------------
	// Level0 file number to trigger write slow down
	//--------------------------------------------------------------------------

	private int getLevel0FileNumTriggerSlowDown() {
		return Integer.parseInt(getInternal(LEVEL0_SLOWDOWN_WRITES_TRIGGER.key()));
	}

	public DefaultConfigurableOptionsFactory setLevel0FileNumTriggerSlowDown(int level0FileNumTriggerSlowDown) {
		Preconditions.checkState(level0FileNumTriggerSlowDown > 0,
			"Invalid configuration " + level0FileNumTriggerSlowDown + " for level0 file number to " +
				"trigger write slow down.");
		setInternal(LEVEL0_SLOWDOWN_WRITES_TRIGGER.key(), String.valueOf(level0FileNumTriggerSlowDown));

		return this;
	}

	//--------------------------------------------------------------------------
	// Level0 file number to trigger compaction
	//--------------------------------------------------------------------------

	private int getLevel0FileNumTriggerStop() {
		return Integer.parseInt(getInternal(LEVEL0_STOP_WRITES_TRIGGER.key()));
	}

	public DefaultConfigurableOptionsFactory setLevel0FileNumTriggerStop(int level0FileNumTriggerStop) {
		Preconditions.checkState(level0FileNumTriggerStop > 0,
			"Invalid configuration " + level0FileNumTriggerStop + " for level0 file number to " +
				"trigger write stop.");
		setInternal(LEVEL0_STOP_WRITES_TRIGGER.key(), String.valueOf(level0FileNumTriggerStop));

		return this;
	}

	//--------------------------------------------------------------------------
	// File size multiplier for level compaction in RocksDB
	//--------------------------------------------------------------------------

	private int getTargetFileSizeMultiplier() {
		return Integer.parseInt(getInternal(TARGET_FILE_SIZE_MULTIPLIER.key()));
	}

	public DefaultConfigurableOptionsFactory setTargetFileSizeMultiplier(int targetFileSizeMultiplier) {
		Preconditions.checkState(targetFileSizeMultiplier > 0,
			"Invalid configuration " + targetFileSizeMultiplier + " for target file size multiplier.");
		setInternal(TARGET_FILE_SIZE_MULTIPLIER.key(), String.valueOf(targetFileSizeMultiplier));

		return this;
	}

	//--------------------------------------------------------------------------
	// Max Bytes Level multiplier for level compaction in RocksDB
	//--------------------------------------------------------------------------

	private double getMaxBytesLevelMultiplier() {
		return Double.parseDouble(getInternal(MAX_BYTES_LEVEL_MULTIPLIER.key()));
	}

	public DefaultConfigurableOptionsFactory setMaxBytesLevelMultiplier(double maxBytesLevelMultiplier) {
		Preconditions.checkState(maxBytesLevelMultiplier > 0,
			"Invalid configuration " + maxBytesLevelMultiplier + " for max bytes level multiplier.");
		setInternal(MAX_BYTES_LEVEL_MULTIPLIER.key(), String.valueOf(maxBytesLevelMultiplier));

		return this;
	}

	//--------------------------------------------------------------------------
	// Max Compaction Bytes for level compaction in RocksDB
	//--------------------------------------------------------------------------

	private long getMaxCompactionBytes() {
		return MemorySize.parseBytes(getInternal(MAX_COMPACTION_BYTES.key()));
	}

	public DefaultConfigurableOptionsFactory setMaxCompactionBytes(String maxCompactionBytes) {
		Preconditions.checkArgument(MemorySize.parseBytes(maxCompactionBytes) > 0,
			"Invalid configuration " + maxCompactionBytes + " for max compaction bytes.");
		setInternal(MAX_COMPACTION_BYTES.key(), maxCompactionBytes);
		return this;
	}

	//--------------------------------------------------------------------------
	// Size ratio for Universal compaction in RocksDB
	//--------------------------------------------------------------------------

	private int getUniversalSizeRatio() {
		return Integer.parseInt(getInternal(UNIVERSAL_SIZE_RATIO.key()));
	}

	public DefaultConfigurableOptionsFactory setUniversalSizeRatio(int sizeRatio) {
		Preconditions.checkState(sizeRatio > 0,
			"Invalid configuration " + sizeRatio + " for universal size ratio.");
		setInternal(UNIVERSAL_SIZE_RATIO.key(), String.valueOf(sizeRatio));

		return this;
	}

	//--------------------------------------------------------------------------
	// Merge window min for Universal compaction in RocksDB
	//--------------------------------------------------------------------------

	private int getUniversalMergeWindowMin() {
		return Integer.parseInt(getInternal(UNIVERSAL_MERGE_WINDOW_MIN.key()));
	}

	public DefaultConfigurableOptionsFactory setUniversalMergeWindowMin(int universalMergeWindowMin) {
		Preconditions.checkState(universalMergeWindowMin > 0,
			"Invalid configuration " + universalMergeWindowMin + " for universal merge window min.");
		setInternal(UNIVERSAL_MERGE_WINDOW_MIN.key(), String.valueOf(universalMergeWindowMin));

		return this;
	}

	//--------------------------------------------------------------------------
	// Merge window max for Universal compaction in RocksDB
	//--------------------------------------------------------------------------

	private int getUniversalMergeWindowMax() {
		return Integer.parseInt(getInternal(UNIVERSAL_MERGE_WINDOW_MAX.key()));
	}

	public DefaultConfigurableOptionsFactory setUniversalMergeWindowMax(int universalMergeWindowMax) {
		Preconditions.checkState(universalMergeWindowMax > 0,
			"Invalid configuration " + universalMergeWindowMax + " for universal merge window max.");
		setInternal(UNIVERSAL_MERGE_WINDOW_MAX.key(), String.valueOf(universalMergeWindowMax));

		return this;
	}

	private static final ConfigOption<?>[] CANDIDATE_CONFIGS = new ConfigOption<?>[] {
		// configurable DBOptions
		MAX_BACKGROUND_THREADS,
		MAX_OPEN_FILES,
		LOG_LEVEL,

		// configurable ColumnFamilyOptions
		COMPACTION_STYLE,
		USE_DYNAMIC_LEVEL_SIZE,
		TARGET_FILE_SIZE_BASE,
		MAX_SIZE_LEVEL_BASE,
		WRITE_BUFFER_SIZE,
		MAX_WRITE_BUFFER_NUMBER,
		MIN_WRITE_BUFFER_NUMBER_TO_MERGE,
		BLOCK_SIZE,
		METADATA_BLOCK_SIZE,
		BLOCK_CACHE_SIZE,
		BLOCK_CACHE_INDEX,
		LEVEL0_FILE_NUM_COMPACTION_TRIGGER,
		LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MAX,
		LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MIN,
		LEVEL0_SLOWDOWN_WRITES_TRIGGER,
		LEVEL0_STOP_WRITES_TRIGGER,
		TARGET_FILE_SIZE_MULTIPLIER,
		MAX_BYTES_LEVEL_MULTIPLIER,
		MAX_COMPACTION_BYTES,
		UNIVERSAL_SIZE_RATIO,
		UNIVERSAL_MERGE_WINDOW_MIN,
		UNIVERSAL_MERGE_WINDOW_MAX
	};

	private static final Set<ConfigOption<?>> POSITIVE_INT_CONFIG_SET = new HashSet<>(Arrays.asList(
		MAX_BACKGROUND_THREADS,
		MAX_WRITE_BUFFER_NUMBER,
		MIN_WRITE_BUFFER_NUMBER_TO_MERGE,

		LEVEL0_FILE_NUM_COMPACTION_TRIGGER,
		LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MAX,
		LEVEL0_FILE_NUM_COMPACTION_TRIGGER_MIN,
		LEVEL0_SLOWDOWN_WRITES_TRIGGER,
		LEVEL0_STOP_WRITES_TRIGGER,
		TARGET_FILE_SIZE_MULTIPLIER,

		UNIVERSAL_SIZE_RATIO,
		UNIVERSAL_MERGE_WINDOW_MIN,
		UNIVERSAL_MERGE_WINDOW_MAX
	));

	private static final Set<ConfigOption<?>> SIZE_CONFIG_SET = new HashSet<>(Arrays.asList(
		TARGET_FILE_SIZE_BASE,
		MAX_SIZE_LEVEL_BASE,
		WRITE_BUFFER_SIZE,
		METADATA_BLOCK_SIZE,
		BLOCK_SIZE,
		BLOCK_CACHE_SIZE,
		MAX_COMPACTION_BYTES
	));

	/**
	 * Creates a {@link DefaultConfigurableOptionsFactory} instance from a {@link Configuration}.
	 *
	 * <p>If no options within {@link RocksDBConfigurableOptions} has ever been configured,
	 * the created OptionsFactory would not override anything defined in {@link PredefinedOptions}.
	 *
	 * @param configuration Configuration to be used for the ConfigurableOptionsFactory creation
	 * @return A ConfigurableOptionsFactory created from the given configuration
	 */
	@Override
	public DefaultConfigurableOptionsFactory configure(Configuration configuration) {
		for (ConfigOption<?> option : CANDIDATE_CONFIGS) {
			Optional<?> newValue = configuration.getOptional(option);

			if (newValue.isPresent()) {
				checkArgumentValid(option, newValue.get());
				this.configuredOptions.put(option.key(), newValue.get().toString());
			}
		}
		return this;
	}

	@Override
	public String toString() {
		return "DefaultConfigurableOptionsFactory{" +
			"configuredOptions=" + configuredOptions +
			'}';
	}

	/**
	 * Helper method to check whether the (key,value) is valid through given configuration and returns the formatted value.
	 *
	 * @param option The configuration key which is configurable in {@link RocksDBConfigurableOptions}.
	 * @param value The value within given configuration.
	 */
	private static void checkArgumentValid(ConfigOption<?> option, Object value) {
		final String key = option.key();

		if (POSITIVE_INT_CONFIG_SET.contains(option)) {
			Preconditions.checkArgument((Integer) value  > 0,
				"Configured value for key: " + key + " must be larger than 0.");
		} else if (SIZE_CONFIG_SET.contains(option)) {
			Preconditions.checkArgument(((MemorySize) value).getBytes() > 0,
				"Configured size for key" + key + " must be larger than 0.");
		}
	}

	/**
	 * Sets the configuration with (key, value) if the key is predefined, otherwise throws IllegalArgumentException.
	 *
	 * @param key The configuration key, if key is not predefined, throws IllegalArgumentException out.
	 * @param value The configuration value.
	 */
	private void setInternal(String key, String value) {
		Preconditions.checkArgument(value != null && !value.isEmpty(),
			"The configuration value must not be empty.");

		configuredOptions.put(key, value);
	}

	/**
	 * Returns the value in string format with the given key.
	 *
	 * @param key The configuration-key to query in string format.
	 */
	private String getInternal(String key) {
		Preconditions.checkArgument(configuredOptions.containsKey(key),
			"The configuration " + key + " has not been configured.");

		return configuredOptions.get(key);
	}
}
