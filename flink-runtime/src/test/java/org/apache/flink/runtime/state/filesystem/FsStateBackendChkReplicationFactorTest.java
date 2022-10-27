package org.apache.flink.runtime.state.filesystem;

import org.apache.flink.api.common.JobID;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.fs.local.LocalFileSystem;
import org.apache.flink.runtime.state.CheckpointStorageLocationReference;
import org.apache.flink.runtime.state.CheckpointedStateScope;
import org.apache.flink.runtime.state.CheckpointStorage;
import org.apache.flink.util.TernaryBoolean;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;

import static org.junit.Assert.assertEquals;

public class FsStateBackendChkReplicationFactorTest {

	private final int fakeFileStateSizeThreshold = 100;
	private final int fakeWriteBufferSize = 4096;
	private final int fakeChkFileReplicationFactor = 2;
	private final boolean fakeAsynchronousSnapshots = false;

	@Rule
	public final TemporaryFolder tmp = new TemporaryFolder();

	@Test
	public void testFsStateBackendReplicationFactor() throws IOException {
		final Path fakeChkPath = new Path(Path.fromLocalFile(tmp.newFolder()), "/checkpoints");
		final URI fakeUri = fakeChkPath.toUri();
		// first, construct a FsStateBackend object and test its variable.
		FsStateBackend fsStateBackend = new FsStateBackend(fakeUri, null,
			fakeFileStateSizeThreshold, fakeWriteBufferSize, fakeChkFileReplicationFactor,
				TernaryBoolean.fromBoolean(fakeAsynchronousSnapshots));
		assertEquals(fakeChkFileReplicationFactor, fsStateBackend.getChkFileReplicationFactor());
		assertEquals(fakeFileStateSizeThreshold, fsStateBackend.getMinFileSizeThreshold());
		assertEquals(fakeAsynchronousSnapshots, fsStateBackend.isUsingAsynchronousSnapshots());

		// second, test checkpointStorage from FsStateBackend.
		CheckpointStorage checkpointStorage =
				fsStateBackend.createCheckpointStorage(new JobID(123, 123));
		FsCheckpointStorage fsCheckpointStorage = (FsCheckpointStorage)(checkpointStorage);
		assertEquals(fakeChkFileReplicationFactor, fsCheckpointStorage.getChkFileReplicationFactor());
	}

	@Test
	public void testFsCheckpointStorageReplicationFactor() throws Exception {
		final Path checkpointDir = new Path(Path.fromLocalFile(tmp.newFolder()),"/checkpoints");
		final FileSystem fs = new LocalFileSystem();

		FsCheckpointStorage storage = new FsCheckpointStorage(fs, checkpointDir, null,
			null, new JobID(), fakeFileStateSizeThreshold,
			fakeWriteBufferSize, fakeChkFileReplicationFactor);
		assertEquals(fakeChkFileReplicationFactor, storage.getChkFileReplicationFactor());

		storage.initializeBaseLocations();
		// acquire FsCheckpointStorageLocation though initializeLocationForCheckpoint()
		FsCheckpointStorageLocation location = (FsCheckpointStorageLocation)
				storage.initializeLocationForCheckpoint(96562);
		assertEquals(fakeChkFileReplicationFactor, location.getChkFileReplicationFactor());

		// reacquire FsCheckpointStorageLocation though resolveCheckpointStorageLocation
		location = (FsCheckpointStorageLocation) storage.resolveCheckpointStorageLocation(96563, CheckpointStorageLocationReference.getDefault());
		assertEquals(fakeChkFileReplicationFactor, location.getChkFileReplicationFactor());

		// create FsCheckpointStateOutputStream
		FsCheckpointStreamFactory.FsCheckpointStateOutputStream fsCheckpointStateOutputStream =
				location.createCheckpointStateOutputStream(CheckpointedStateScope.EXCLUSIVE);
		assertEquals(fakeChkFileReplicationFactor, fsCheckpointStateOutputStream.getChkFileReplicationFactor());
	}
}
