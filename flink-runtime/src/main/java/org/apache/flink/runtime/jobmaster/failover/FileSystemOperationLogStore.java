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

package org.apache.flink.runtime.jobmaster.failover;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.Preconditions;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;

public class FileSystemOperationLogStore implements OperationLogStore {
	private static final Logger logger = LoggerFactory.getLogger(FileSystemOperationLogStore.class);

	private static final String logNamePrefix = "operation.log.";

	private final FileSystem fileSystem;
	private final Path workingDir;
	private final long flushIntervalMs;

	private Path filePath;
	private DataOutputStream outputStream;
	private FileFlusher fileFlusher;
	private FileSystemOperationLogReader opLogReader;

	private volatile boolean currupted = false;

	public FileSystemOperationLogStore(JobID jobID, Configuration configuration) {
		String haRootPath = configuration.getValue(HighAvailabilityOptions.HA_STORAGE_PATH);
		if (StringUtils.isEmpty(haRootPath)) {
			throw new IllegalConfigurationException(String.format("Can not store operation log without" +
				" high-availability storage path, Config HA path through key '%s'",
				HighAvailabilityOptions.HA_STORAGE_PATH));
		}
		Path clusterStoragePath = new Path(haRootPath, configuration.getString(HighAvailabilityOptions.HA_CLUSTER_ID));

		this.workingDir = new Path(new Path(clusterStoragePath, jobID.toString()), "jobmaster-op-log");
		this.flushIntervalMs = configuration.getLong(JobManagerOptions.OPERATION_LOG_FLUSH_INTERVAL);
		try {
			this.fileSystem = workingDir.getFileSystem();
		} catch (IOException ioException) {
			throw new FlinkRuntimeException("Fail to get file system");
		}
	}

	@Override
	public void start() {
		try {
			if (!fileSystem.exists(workingDir)) {
				fileSystem.mkdirs(workingDir);
			}

			for (int i = 1; ; ++i) {
				Path path = new Path(workingDir, logNamePrefix + i);
				if (!fileSystem.exists(path)) {
					outputStream = new DataOutputStream(fileSystem.create(path, FileSystem.WriteMode.NO_OVERWRITE));
					filePath = path;
					assert !fileSystem.exists(new Path(workingDir, logNamePrefix + (i + 1)));
					logger.info("Operation log will be written to {}", filePath);
					break;
				}
			}

			fileFlusher = new FileFlusher();
			fileFlusher.start();
		} catch (IOException ioException) {
			throw new FlinkRuntimeException("Fail to start file system log store.", ioException);
		}
	}

	@Override
	public void stop() {
		try {
			if (outputStream != null) {
				outputStream.flush();
				outputStream.close();
				outputStream = null;
			}
		} catch (Exception e) {
			logger.warn("Fail to stop {} when close outputStream.", filePath.getName(), e);
		}

		try {
			if (fileFlusher != null) {
				fileFlusher.interrupt();
				fileFlusher.join();
				fileFlusher = null;
			}
		} catch (Exception e) {
			logger.warn("Fail to stop {} when close fileFlusher.", filePath.getName(), e);
		}

		try {
			if (opLogReader != null) {
				opLogReader.close();
				opLogReader = null;
			}
		} catch (Exception e) {
			logger.warn("Fail to stop {} when close opLogReader.", filePath.getName(), e);
		}
	}

	@Override
	public void clear() {
		stop();
		try {
			fileSystem.delete(workingDir, true);
		} catch (IOException e) {
			logger.warn("Fail to delete the {}", workingDir.getName(), e);
		}
	}

	@Override
	public void writeOpLog(@Nonnull OperationLog opLog) {
		Preconditions.checkNotNull(outputStream);

		logger.debug("Writing a operation log on file system at {} while {}.", filePath, currupted);

		try {
			if (!currupted) {
				byte[] bytes = InstantiationUtil.serializeObject(opLog);
				outputStream.writeInt(bytes.length);
				outputStream.write(bytes);
			}
		} catch (Exception e) {
			logger.warn("Write log meet error, will not record log any more.", e);
			currupted = true;
		}
	}

	@Override
	public OperationLog readOpLog() {
		if (opLogReader == null) {
			opLogReader = new FileSystemOperationLogReader();
		}
		return opLogReader.read();
	}

	private class FileFlusher extends Thread {
		@Override
		public void run() {
			while (outputStream != null && !currupted) {
				try {
					outputStream.flush();
					Thread.sleep(flushIntervalMs);
				} catch (Exception e) {
					logger.warn("Fail to flush the log to file.", e);
				}
			}
		}
	}

	private class FileSystemOperationLogReader {
		private DataInputStream inputStream;
		private int index = 1;

		public FileSystemOperationLogReader() {
			try {
				inputStream = new DataInputStream(fileSystem.open(new Path(workingDir, logNamePrefix + index++)));
			} catch (IOException e) {
				throw new FlinkRuntimeException("Can not init open path " + filePath, e);
			}
		}

		public OperationLog read() {
			try {
				OperationLog operationLog = null;
				while (operationLog == null) {
					try {
						int logLength = inputStream.readInt();
						byte[] logBytes = new byte[logLength];
						int logReadLen = inputStream.read(logBytes);
						if (logLength == logReadLen) {
							operationLog = InstantiationUtil
								.deserializeObject(logBytes, ClassLoader.getSystemClassLoader());
						} else {
							String message = String.format("Fail to read log from %s%s, expected length %s, only read %s",
								logNamePrefix, index - 1, logLength, logReadLen);
							throw new IOException(message);
						}
					} catch (EOFException e) {
						Path path = new Path(workingDir, logNamePrefix + index++);
						if (fileSystem.exists(path)) {
							inputStream.close();
							inputStream = new DataInputStream(fileSystem.open(path));
						} else {
							break;
						}
					}
				}
				return operationLog;
			} catch (Exception e) {
				throw new FlinkRuntimeException("Cannot read next opLog from opLog store.", e);
			}
		}

		public void close() throws IOException {
			if (inputStream != null) {
				inputStream.close();
				inputStream = null;
			}
		}
	}
}
