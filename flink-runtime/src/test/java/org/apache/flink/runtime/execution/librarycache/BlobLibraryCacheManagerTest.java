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

package org.apache.flink.runtime.execution.librarycache;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.BlobServerOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.core.fs.hadoop.HadoopFsCleanupStrategy;
import org.apache.flink.core.testutils.OneShotLatch;
import org.apache.flink.runtime.blob.BlobServer;
import org.apache.flink.runtime.blob.PermanentBlobCache;
import org.apache.flink.runtime.blob.PermanentBlobKey;
import org.apache.flink.runtime.blob.PermanentBlobService;
import org.apache.flink.runtime.blob.VoidBlobStore;
import org.apache.flink.runtime.jobgraph.JobGreyscaleUpgradeInfos;
import org.apache.flink.testutils.junit.FailsInGHAContainerWithRootUser;
import org.apache.flink.util.FlinkUserCodeClassLoaders;
import org.apache.flink.util.OperatingSystem;
import org.apache.flink.util.TestLogger;
import org.apache.flink.util.UserCodeClassLoader;

import org.apache.hadoop.fs.FileSystem;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.apache.flink.runtime.blob.BlobServerCleanupTest.checkFileCountForJob;
import static org.apache.flink.runtime.blob.BlobServerCleanupTest.checkFilesExist;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;

/** Tests for {@link BlobLibraryCacheManager}. */
@RunWith(Parameterized.class)
public class BlobLibraryCacheManagerTest extends TestLogger {

    @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Parameterized.Parameters(name = "Use system class loader: {0}")
    public static List<Boolean> useSystemClassLoader() {
        return Arrays.asList(true, false);
    }

    @Parameterized.Parameter public boolean wrapsSystemClassLoader;

    /**
     * Tests that the {@link BlobLibraryCacheManager} cleans up after the class loader leases for
     * different jobs are closed.
     */
    @Test
    public void testLibraryCacheManagerDifferentJobsCleanup() throws Exception {

        JobID jobId1 = new JobID();
        JobID jobId2 = new JobID();
        List<PermanentBlobKey> keys1 = new ArrayList<>();
        List<PermanentBlobKey> keys2 = new ArrayList<>();
        BlobServer server = null;
        PermanentBlobCache cache = null;
        BlobLibraryCacheManager libCache = null;

        final byte[] buf = new byte[128];

        try {
            Configuration config = new Configuration();
            config.setLong(BlobServerOptions.CLEANUP_INTERVAL, 1L);

            server = new BlobServer(config, temporaryFolder.newFolder(), new VoidBlobStore());
            server.start();
            InetSocketAddress serverAddress = new InetSocketAddress("localhost", server.getPort());
            cache =
                    new PermanentBlobCache(
                            config,
                            temporaryFolder.newFolder(),
                            new VoidBlobStore(),
                            serverAddress);

            keys1.add(server.putPermanent(jobId1, buf));
            buf[0] += 1;
            keys1.add(server.putPermanent(jobId1, buf));
            keys2.add(server.putPermanent(jobId2, buf));

            libCache = createBlobLibraryCacheManager(cache);
            cache.registerJob(jobId1);
            cache.registerJob(jobId2);

            assertEquals(0, libCache.getNumberOfManagedJobs());
            assertEquals(
                    0,
                    libCache.getNumberOfReferenceHolders(
                            jobId1, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            checkFileCountForJob(2, jobId1, server);
            checkFileCountForJob(0, jobId1, cache);
            checkFileCountForJob(1, jobId2, server);
            checkFileCountForJob(0, jobId2, cache);

            final LibraryCacheManager.ClassLoaderLease classLoaderLeaseJob1 =
                    libCache.registerClassLoaderLease(
                            jobId1, JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
            final UserCodeClassLoader classLoader1 =
                    classLoaderLeaseJob1.getOrResolveClassLoader(keys1, Collections.emptyList());

            assertEquals(1, libCache.getNumberOfManagedJobs());
            assertEquals(
                    1,
                    libCache.getNumberOfReferenceHolders(
                            jobId1, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(
                    0,
                    libCache.getNumberOfReferenceHolders(
                            jobId2, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(2, checkFilesExist(jobId1, keys1, cache, false));
            checkFileCountForJob(2, jobId1, server);
            checkFileCountForJob(2, jobId1, cache);
            assertEquals(0, checkFilesExist(jobId2, keys2, cache, false));
            checkFileCountForJob(1, jobId2, server);
            checkFileCountForJob(0, jobId2, cache);

            final LibraryCacheManager.ClassLoaderLease classLoaderLeaseJob2 =
                    libCache.registerClassLoaderLease(
                            jobId2, JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
            final UserCodeClassLoader classLoader2 =
                    classLoaderLeaseJob2.getOrResolveClassLoader(keys2, Collections.emptyList());
            assertThat(classLoader1, not(sameInstance(classLoader2)));

            try {
                classLoaderLeaseJob2.getOrResolveClassLoader(keys1, Collections.<URL>emptyList());
                fail("Should fail with an IllegalStateException");
            } catch (IllegalStateException e) {
                // that's what we want
            }

            try {
                classLoaderLeaseJob2.getOrResolveClassLoader(
                        keys2, Collections.singletonList(new URL("file:///tmp/does-not-exist")));
                fail("Should fail with an IllegalStateException");
            } catch (IllegalStateException e) {
                // that's what we want
            }

            assertEquals(2, libCache.getNumberOfManagedJobs());
            assertEquals(
                    1,
                    libCache.getNumberOfReferenceHolders(
                            jobId1, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(
                    1,
                    libCache.getNumberOfReferenceHolders(
                            jobId2, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(2, checkFilesExist(jobId1, keys1, cache, false));
            checkFileCountForJob(2, jobId1, server);
            checkFileCountForJob(2, jobId1, cache);
            assertEquals(1, checkFilesExist(jobId2, keys2, cache, false));
            checkFileCountForJob(1, jobId2, server);
            checkFileCountForJob(1, jobId2, cache);

            classLoaderLeaseJob1.release();

            assertEquals(1, libCache.getNumberOfManagedJobs());
            assertEquals(
                    0,
                    libCache.getNumberOfReferenceHolders(
                            jobId1, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(
                    1,
                    libCache.getNumberOfReferenceHolders(
                            jobId2, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(2, checkFilesExist(jobId1, keys1, cache, false));
            checkFileCountForJob(2, jobId1, server);
            checkFileCountForJob(2, jobId1, cache);
            assertEquals(1, checkFilesExist(jobId2, keys2, cache, false));
            checkFileCountForJob(1, jobId2, server);
            checkFileCountForJob(1, jobId2, cache);

            classLoaderLeaseJob2.release();

            assertEquals(0, libCache.getNumberOfManagedJobs());
            assertEquals(
                    0,
                    libCache.getNumberOfReferenceHolders(
                            jobId1, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(
                    0,
                    libCache.getNumberOfReferenceHolders(
                            jobId2, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(2, checkFilesExist(jobId1, keys1, cache, false));
            checkFileCountForJob(2, jobId1, server);
            checkFileCountForJob(2, jobId1, cache);
            assertEquals(1, checkFilesExist(jobId2, keys2, cache, false));
            checkFileCountForJob(1, jobId2, server);
            checkFileCountForJob(1, jobId2, cache);

            // only PermanentBlobCache#releaseJob() calls clean up files (tested in
            // BlobCacheCleanupTest etc.
        } finally {
            if (libCache != null) {
                libCache.shutdown();
            }

            // should have been closed by the libraryCacheManager, but just in case
            if (cache != null) {
                cache.close();
            }

            if (server != null) {
                server.close();
            }
        }
    }

    /**
     * Tests that the {@link BlobLibraryCacheManager} cleans up after all class loader leases for a
     * single job a closed.
     */
    @Test
    public void testLibraryCacheManagerCleanup() throws Exception {

        JobID jobId = new JobID();
        List<PermanentBlobKey> keys = new ArrayList<>();
        BlobServer server = null;
        PermanentBlobCache cache = null;
        BlobLibraryCacheManager libCache = null;

        final byte[] buf = new byte[128];

        try {
            Configuration config = new Configuration();
            config.setLong(BlobServerOptions.CLEANUP_INTERVAL, 1L);

            server = new BlobServer(config, temporaryFolder.newFolder(), new VoidBlobStore());
            server.start();
            InetSocketAddress serverAddress = new InetSocketAddress("localhost", server.getPort());
            cache =
                    new PermanentBlobCache(
                            config,
                            temporaryFolder.newFolder(),
                            new VoidBlobStore(),
                            serverAddress);

            keys.add(server.putPermanent(jobId, buf));
            buf[0] += 1;
            keys.add(server.putPermanent(jobId, buf));

            libCache = createBlobLibraryCacheManager(cache);
            cache.registerJob(jobId);

            assertEquals(0, libCache.getNumberOfManagedJobs());
            assertEquals(
                    0,
                    libCache.getNumberOfReferenceHolders(
                            jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            checkFileCountForJob(2, jobId, server);
            checkFileCountForJob(0, jobId, cache);

            final LibraryCacheManager.ClassLoaderLease classLoaderLease1 =
                    libCache.registerClassLoaderLease(
                            jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
            UserCodeClassLoader classLoader1 =
                    classLoaderLease1.getOrResolveClassLoader(keys, Collections.emptyList());

            assertEquals(1, libCache.getNumberOfManagedJobs());
            assertEquals(
                    1,
                    libCache.getNumberOfReferenceHolders(
                            jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(2, checkFilesExist(jobId, keys, cache, true));
            checkFileCountForJob(2, jobId, server);
            checkFileCountForJob(2, jobId, cache);

            final LibraryCacheManager.ClassLoaderLease classLoaderLease2 =
                    libCache.registerClassLoaderLease(
                            jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
            final UserCodeClassLoader classLoader2 =
                    classLoaderLease2.getOrResolveClassLoader(keys, Collections.emptyList());
            assertThat(classLoader1, sameInstance(classLoader2));

            try {
                classLoaderLease1.getOrResolveClassLoader(
                        Collections.emptyList(), Collections.emptyList());
                fail("Should fail with an IllegalStateException");
            } catch (IllegalStateException e) {
                // that's what we want
            }

            try {
                classLoaderLease1.getOrResolveClassLoader(
                        keys, Collections.singletonList(new URL("file:///tmp/does-not-exist")));
                fail("Should fail with an IllegalStateException");
            } catch (IllegalStateException e) {
                // that's what we want
            }

            assertEquals(1, libCache.getNumberOfManagedJobs());
            assertEquals(
                    2,
                    libCache.getNumberOfReferenceHolders(
                            jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(2, checkFilesExist(jobId, keys, cache, true));
            checkFileCountForJob(2, jobId, server);
            checkFileCountForJob(2, jobId, cache);

            classLoaderLease1.release();

            assertEquals(1, libCache.getNumberOfManagedJobs());
            assertEquals(
                    1,
                    libCache.getNumberOfReferenceHolders(
                            jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(2, checkFilesExist(jobId, keys, cache, true));
            checkFileCountForJob(2, jobId, server);
            checkFileCountForJob(2, jobId, cache);

            classLoaderLease2.release();

            assertEquals(0, libCache.getNumberOfManagedJobs());
            assertEquals(
                    0,
                    libCache.getNumberOfReferenceHolders(
                            jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
            assertEquals(2, checkFilesExist(jobId, keys, cache, true));
            checkFileCountForJob(2, jobId, server);
            checkFileCountForJob(2, jobId, cache);

            // only PermanentBlobCache#releaseJob() calls clean up files (tested in
            // BlobCacheCleanupTest etc.
        } finally {
            if (libCache != null) {
                libCache.shutdown();
            }

            // should have been closed by the libraryCacheManager, but just in case
            if (cache != null) {
                cache.close();
            }

            if (server != null) {
                server.close();
            }
        }
    }

    @Test
    @Category(FailsInGHAContainerWithRootUser.class)
    public void testRegisterAndDownload() throws IOException {
        assumeTrue(!OperatingSystem.isWindows()); // setWritable doesn't work on Windows.

        JobID jobId = new JobID();
        BlobServer server = null;
        PermanentBlobCache cache = null;
        BlobLibraryCacheManager libCache = null;
        File cacheDir = null;
        try {
            // create the blob transfer services
            Configuration config = new Configuration();
            config.setLong(BlobServerOptions.CLEANUP_INTERVAL, 1_000_000L);

            server = new BlobServer(config, temporaryFolder.newFolder(), new VoidBlobStore());
            server.start();
            InetSocketAddress serverAddress = new InetSocketAddress("localhost", server.getPort());
            cache =
                    new PermanentBlobCache(
                            config,
                            temporaryFolder.newFolder(),
                            new VoidBlobStore(),
                            serverAddress);

            // upload some meaningless data to the server
            PermanentBlobKey dataKey1 =
                    server.putPermanent(jobId, new byte[] {1, 2, 3, 4, 5, 6, 7, 8});
            PermanentBlobKey dataKey2 =
                    server.putPermanent(jobId, new byte[] {11, 12, 13, 14, 15, 16, 17, 18});

            libCache = createBlobLibraryCacheManager(cache);
            assertEquals(0, libCache.getNumberOfManagedJobs());
            checkFileCountForJob(2, jobId, server);
            checkFileCountForJob(0, jobId, cache);

            // first try to access a non-existing entry
            assertEquals(
                    0,
                    libCache.getNumberOfReferenceHolders(
                            new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION));

            // register some BLOBs as libraries
            {
                Collection<PermanentBlobKey> keys = Collections.singleton(dataKey1);

                cache.registerJob(jobId);
                final LibraryCacheManager.ClassLoaderLease classLoaderLease1 =
                        libCache.registerClassLoaderLease(
                                jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
                final UserCodeClassLoader classLoader1 =
                        classLoaderLease1.getOrResolveClassLoader(keys, Collections.emptyList());
                assertEquals(1, libCache.getNumberOfManagedJobs());
                assertEquals(
                        1,
                        libCache.getNumberOfReferenceHolders(
                                jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
                assertEquals(1, checkFilesExist(jobId, keys, cache, true));
                checkFileCountForJob(2, jobId, server);
                checkFileCountForJob(1, jobId, cache);

                final LibraryCacheManager.ClassLoaderLease classLoaderLease2 =
                        libCache.registerClassLoaderLease(jobId, "another");
                final UserCodeClassLoader classLoader2 =
                        classLoaderLease2.getOrResolveClassLoader(keys, Collections.emptyList());
                assertThat(classLoader1, not(sameInstance(classLoader2)));
                assertEquals(1, libCache.getNumberOfManagedJobs());
                assertEquals(
                        1,
                        libCache.getNumberOfReferenceHolders(
                                jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
                assertEquals(1, libCache.getNumberOfReferenceHolders(jobId, "another"));
                assertEquals(1, checkFilesExist(jobId, keys, cache, true));
                checkFileCountForJob(2, jobId, server);
                checkFileCountForJob(1, jobId, cache);

                // un-register the job
                classLoaderLease1.release();
                // still one task
                assertEquals(1, libCache.getNumberOfManagedJobs());
                assertEquals(
                        0,
                        libCache.getNumberOfReferenceHolders(
                                jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
                assertEquals(1, libCache.getNumberOfReferenceHolders(jobId, "another"));
                assertEquals(1, checkFilesExist(jobId, keys, cache, true));
                checkFileCountForJob(2, jobId, server);
                checkFileCountForJob(1, jobId, cache);

                // unregister the task registration
                classLoaderLease2.release();
                assertEquals(0, libCache.getNumberOfManagedJobs());
                assertEquals(
                        0,
                        libCache.getNumberOfReferenceHolders(
                                jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION));
                assertEquals(0, libCache.getNumberOfReferenceHolders(jobId, "another"));
                // changing the libCache registration does not influence the BLOB stores...
                checkFileCountForJob(2, jobId, server);
                checkFileCountForJob(1, jobId, cache);

                cache.releaseJob(jobId);

                // library is still cached (but not associated with job any more)
                checkFileCountForJob(2, jobId, server);
                checkFileCountForJob(1, jobId, cache);
            }

            // see BlobUtils for the directory layout
            cacheDir = cache.getStorageLocation(jobId, new PermanentBlobKey()).getParentFile();
            assertTrue(cacheDir.exists());

            // make sure no further blobs can be downloaded by removing the write
            // permissions from the directory
            assertTrue(
                    "Could not remove write permissions from cache directory",
                    cacheDir.setWritable(false, false));

            // since we cannot download this library any more, this call should fail
            try {
                cache.registerJob(jobId);
                final LibraryCacheManager.ClassLoaderLease classLoaderLease =
                        libCache.registerClassLoaderLease(
                                jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
                classLoaderLease.getOrResolveClassLoader(
                        Collections.singleton(dataKey2), Collections.emptyList());
                fail("This should fail with an IOException");
            } catch (IOException e) {
                // splendid!
                cache.releaseJob(jobId);
            }
        } finally {
            if (cacheDir != null) {
                if (!cacheDir.setWritable(true, false)) {
                    System.err.println("Could not re-add write permissions to cache directory.");
                }
            }
            if (cache != null) {
                cache.close();
            }
            if (libCache != null) {
                libCache.shutdown();
            }
            if (server != null) {
                server.close();
            }
        }
    }

    @Test(expected = IOException.class)
    public void getOrResolveClassLoader_missingBlobKey_shouldFail() throws IOException {
        final PermanentBlobKey missingKey = new PermanentBlobKey();

        final BlobLibraryCacheManager libraryCacheManager = createSimpleBlobLibraryCacheManager();

        final LibraryCacheManager.ClassLoaderLease classLoaderLease =
                libraryCacheManager.registerClassLoaderLease(
                        new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);

        classLoaderLease.getOrResolveClassLoader(
                Collections.singletonList(missingKey), Collections.emptyList());
    }

    @Test(expected = IllegalStateException.class)
    public void getOrResolveClassLoader_closedLease_shouldFail() throws IOException {
        final BlobLibraryCacheManager libraryCacheManager = createSimpleBlobLibraryCacheManager();

        final LibraryCacheManager.ClassLoaderLease classLoaderLease =
                libraryCacheManager.registerClassLoaderLease(
                        new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);

        classLoaderLease.release();

        classLoaderLease.getOrResolveClassLoader(Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void closingAllLeases_willReleaseUserCodeClassLoader() throws IOException {
        final TestingClassLoader classLoader = new TestingClassLoader();
        final BlobLibraryCacheManager libraryCacheManager =
                new TestingBlobLibraryCacheManagerBuilder()
                        .setClassLoaderFactory(ignored -> classLoader)
                        .build();

        final JobID jobId = new JobID();
        final LibraryCacheManager.ClassLoaderLease classLoaderLease1 =
                libraryCacheManager.registerClassLoaderLease(
                        jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
        final LibraryCacheManager.ClassLoaderLease classLoaderLease2 =
                libraryCacheManager.registerClassLoaderLease(
                        jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION);

        UserCodeClassLoader userCodeClassLoader =
                classLoaderLease1.getOrResolveClassLoader(
                        Collections.emptyList(), Collections.emptyList());

        classLoaderLease1.release();

        assertFalse(classLoader.isClosed());

        classLoaderLease2.release();

        if (wrapsSystemClassLoader) {
            assertEquals(userCodeClassLoader.asClassLoader(), ClassLoader.getSystemClassLoader());
            assertFalse(classLoader.isClosed());
        } else {
            assertTrue(classLoader.isClosed());
        }
    }

    @Test
    public void differentLeasesForSameJobSameVersion_returnSameClassLoader() throws IOException {
        final BlobLibraryCacheManager libraryCacheManager = createSimpleBlobLibraryCacheManager();

        final JobID jobId = new JobID();
        final LibraryCacheManager.ClassLoaderLease classLoaderLease1 =
                libraryCacheManager.registerClassLoaderLease(
                        jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
        final LibraryCacheManager.ClassLoaderLease classLoaderLease2 =
                libraryCacheManager.registerClassLoaderLease(
                        jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION);

        final UserCodeClassLoader classLoader1 =
                classLoaderLease1.getOrResolveClassLoader(
                        Collections.emptyList(), Collections.emptyList());
        final UserCodeClassLoader classLoader2 =
                classLoaderLease2.getOrResolveClassLoader(
                        Collections.emptyList(), Collections.emptyList());

        assertThat(classLoader1, sameInstance(classLoader2));
    }

    @Test
    public void differentLeasesForSameJobDifferentVersion_returnDifferentClassLoader()
            throws IOException {
        final BlobLibraryCacheManager libraryCacheManager = createSimpleBlobLibraryCacheManager();

        final JobID jobId = new JobID();
        final LibraryCacheManager.ClassLoaderLease classLoaderLease1 =
                libraryCacheManager.registerClassLoaderLease(
                        jobId, JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
        final LibraryCacheManager.ClassLoaderLease classLoaderLease2 =
                libraryCacheManager.registerClassLoaderLease(jobId, "another");

        final UserCodeClassLoader classLoader1 =
                classLoaderLease1.getOrResolveClassLoader(
                        Collections.emptyList(), Collections.emptyList());
        final UserCodeClassLoader classLoader2 =
                classLoaderLease2.getOrResolveClassLoader(
                        Collections.emptyList(), Collections.emptyList());

        assertThat(classLoader1, not(sameInstance(classLoader2)));
    }

    @Test(expected = IllegalStateException.class)
    public void closingLibraryCacheManager_invalidatesAllOpenLeases() throws IOException {
        final BlobLibraryCacheManager libraryCacheManager = createSimpleBlobLibraryCacheManager();

        final LibraryCacheManager.ClassLoaderLease classLoaderLease =
                libraryCacheManager.registerClassLoaderLease(
                        new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);

        libraryCacheManager.shutdown();

        classLoaderLease.getOrResolveClassLoader(Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void closingLibraryCacheManager_closesClassLoader() throws IOException {
        final TestingClassLoader classLoader = new TestingClassLoader();
        final BlobLibraryCacheManager libraryCacheManager =
                new TestingBlobLibraryCacheManagerBuilder()
                        .setClassLoaderFactory(ignored -> classLoader)
                        .build();

        final LibraryCacheManager.ClassLoaderLease classLoaderLease =
                libraryCacheManager.registerClassLoaderLease(
                        new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
        UserCodeClassLoader userCodeClassLoader =
                classLoaderLease.getOrResolveClassLoader(
                        Collections.emptyList(), Collections.emptyList());

        libraryCacheManager.shutdown();

        if (wrapsSystemClassLoader) {
            assertEquals(userCodeClassLoader.asClassLoader(), ClassLoader.getSystemClassLoader());
            assertFalse(classLoader.isClosed());
        } else {
            assertTrue(classLoader.isClosed());
        }
    }

    @Test
    public void releaseUserCodeClassLoader_willRunReleaseHooks()
            throws IOException, InterruptedException {
        final BlobLibraryCacheManager libraryCacheManager =
                new TestingBlobLibraryCacheManagerBuilder().build();

        final LibraryCacheManager.ClassLoaderLease classLoaderLease =
                libraryCacheManager.registerClassLoaderLease(
                        new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
        final UserCodeClassLoader userCodeClassLoader =
                classLoaderLease.getOrResolveClassLoader(
                        Collections.emptyList(), Collections.emptyList());

        final OneShotLatch releaseHookLatch = new OneShotLatch();
        userCodeClassLoader.registerReleaseHookIfAbsent("test", releaseHookLatch::trigger);

        // this should trigger the release of the class loader
        classLoaderLease.release();

        releaseHookLatch.await();
    }

    @Test
    public void releaseUserCodeClassLoader_willRegisterOnce()
            throws IOException, InterruptedException {
        final BlobLibraryCacheManager libraryCacheManager =
                new TestingBlobLibraryCacheManagerBuilder().build();

        final LibraryCacheManager.ClassLoaderLease classLoaderLease =
                libraryCacheManager.registerClassLoaderLease(
                        new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
        final UserCodeClassLoader userCodeClassLoader =
                classLoaderLease.getOrResolveClassLoader(
                        Collections.emptyList(), Collections.emptyList());

        final OneShotLatch releaseHookLatch = new OneShotLatch();
        userCodeClassLoader.registerReleaseHookIfAbsent("test", releaseHookLatch::trigger);
        userCodeClassLoader.registerReleaseHookIfAbsent(
                "test",
                () -> {
                    throw new RuntimeException("This hook is not expected to be executed");
                });

        classLoaderLease.release();

        // this will wait forever if the second hook gets registered
        releaseHookLatch.await();
    }

    private BlobLibraryCacheManager createSimpleBlobLibraryCacheManager() throws IOException {
        return new TestingBlobLibraryCacheManagerBuilder().build();
    }

    private BlobLibraryCacheManager createBlobLibraryCacheManager(
            PermanentBlobCache permanentBlobCache) throws IOException {
        return new TestingBlobLibraryCacheManagerBuilder()
                .setPermanentBlobCache(permanentBlobCache)
                .build();
    }

    private final class TestingBlobLibraryCacheManagerBuilder {
        private PermanentBlobService permanentBlobCache;
        private BlobLibraryCacheManager.ClassLoaderFactory classLoaderFactory =
                BlobLibraryCacheManager.defaultClassLoaderFactory(
                        FlinkUserCodeClassLoaders.ResolveOrder.CHILD_FIRST,
                        new String[0],
                        null,
                        true);
        private Configuration configuration = new Configuration();

        private TestingBlobLibraryCacheManagerBuilder() throws IOException {
            final Configuration blobClientConfig = new Configuration();
            this.permanentBlobCache =
                    new PermanentBlobCache(
                            blobClientConfig,
                            temporaryFolder.newFolder(),
                            new VoidBlobStore(),
                            null);
        }

        public TestingBlobLibraryCacheManagerBuilder setPermanentBlobCache(
                PermanentBlobService permanentBlobCache) {
            this.permanentBlobCache = permanentBlobCache;
            return this;
        }

        public TestingBlobLibraryCacheManagerBuilder setClassLoaderFactory(
                BlobLibraryCacheManager.ClassLoaderFactory classLoaderFactory) {
            this.classLoaderFactory = classLoaderFactory;
            return this;
        }

        public TestingBlobLibraryCacheManagerBuilder setConfiguration(Configuration configuration) {
            this.configuration = configuration;
            return this;
        }

        BlobLibraryCacheManager build() {
            return new BlobLibraryCacheManager(
                    permanentBlobCache, classLoaderFactory, wrapsSystemClassLoader, configuration);
        }
    }

    private static final class TestingClassLoader extends URLClassLoader {
        private boolean isClosed;

        private TestingClassLoader() {
            super(new URL[0]);
            isClosed = false;
        }

        @Override
        public void close() throws IOException {
            super.close();

            isClosed = true;
        }

        private boolean isClosed() {
            return isClosed;
        }
    }

    // -----------------------------------------------------------------------
    // Hadoop FileSystem cache cleanup strategy tests
    // -----------------------------------------------------------------------

    /** Obtains the live {@code Cache.map} from {@code FileSystem.CACHE} via reflection. */
    @SuppressWarnings("unchecked")
    private Map<Object, FileSystem> getHadoopFileSystemCacheMap() throws Exception {
        Field cacheField = FileSystem.class.getDeclaredField("CACHE");
        cacheField.setAccessible(true);
        Object cache = cacheField.get(null);
        Field mapField = cache.getClass().getDeclaredField("map");
        mapField.setAccessible(true);
        Map<Object, FileSystem> map = (Map<Object, FileSystem>) mapField.get(cache);
        return map == null ? Collections.emptyMap() : map;
    }

    /**
     * Removes the given FileSystem instance from the Hadoop FileSystem cache without affecting any
     * other entries. Should be called in {@code finally} blocks to clean up only what the current
     * test created.
     */
    private void removeFromHadoopFsCache(FileSystem fs) throws Exception {
        if (fs == null) {
            return;
        }
        Map<Object, FileSystem> cacheMap = getHadoopFileSystemCacheMap();
        cacheMap.entrySet().removeIf(e -> e.getValue() == fs);
    }

    /**
     * Returns {@code true} if the given FileSystem instance is still present in the Hadoop
     * FileSystem cache.
     */
    private boolean isInHadoopFsCache(FileSystem fs) throws Exception {
        return getHadoopFileSystemCacheMap().containsValue(fs);
    }

    /**
     * Creates a Hadoop FileSystem whose {@link org.apache.hadoop.conf.Configuration} has its
     * ClassLoader set to {@code cl}. Uses a unique URI (based on {@code uniqueKey}) to ensure the
     * Hadoop Cache gives this instance a distinct key, allowing multiple FS instances with
     * different ClassLoaders to coexist in the cache during a single test.
     *
     * <p>The caller is responsible for removing this entry from the cache via {@link
     * #removeFromHadoopFsCache} when the test is done.
     */
    /**
     * Creates a Hadoop {@link FileSystem} instance associated with {@code cl} and inserts it into
     * the Hadoop FileSystem cache under a unique key.
     *
     * <p>Hadoop's {@code Cache.Key} is derived from {@code (scheme, authority, ugi)}, so we use the
     * {@code uniqueKey} as the host part of a {@code file://} URI to guarantee a distinct cache
     * entry for each call. This allows multiple FS instances with different ClassLoaders to coexist
     * in the cache within a single test.
     *
     * <p>The caller must remove this entry from the cache via {@link #removeFromHadoopFsCache} when
     * the test is done; this confines cleanup to only the entries the test itself created.
     */
    private FileSystem createHadoopFsCacheEntry(ClassLoader cl, String uniqueKey) throws Exception {
        org.apache.hadoop.conf.Configuration hadoopConf =
                new org.apache.hadoop.conf.Configuration();
        hadoopConf.setClassLoader(cl);
        // Use uniqueKey as the authority (host) of the URI. Hadoop's Cache.Key is based on
        // (scheme, authority, ugi), so different authority values produce distinct cache entries
        // even for the same scheme. The file:// FS implementation ignores the host part when
        // accessing the local filesystem, so this is safe for testing purposes.
        return FileSystem.get(new URI("file://" + uniqueKey), hadoopConf);
    }

    /**
     * NONE strategy: the FileSystem instance created in this test must still be present in the
     * cache after lease release. The test removes only its own FS entry in the {@code finally}
     * block.
     */
    @Test
    public void testHadoopFsCleanup_noneStrategyDoesNotCleanup() throws Exception {
        Configuration config = new Configuration();
        config.set(CoreOptions.HADOOP_FS_CLEANUP_STRATEGY, HadoopFsCleanupStrategy.NONE);

        BlobLibraryCacheManager mgr =
                new TestingBlobLibraryCacheManagerBuilder().setConfiguration(config).build();

        LibraryCacheManager.ClassLoaderLease lease =
                mgr.registerClassLoaderLease(new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
        ClassLoader cl =
                lease.getOrResolveClassLoader(Collections.emptyList(), Collections.emptyList())
                        .asClassLoader();

        FileSystem fs = createHadoopFsCacheEntry(cl, "none-test");
        try {
            assertTrue("fs should be in cache before release", isInHadoopFsCache(fs));

            lease.release();

            // NONE strategy must not touch the cache – fs should still be there
            assertTrue("NONE strategy must not remove fs from Hadoop cache", isInHadoopFsCache(fs));
        } finally {
            removeFromHadoopFsCache(fs);
        }
    }

    /**
     * CLOSE_ALL strategy: the FileSystem instance created in this test must be absent from the
     * cache after lease release. Because CLOSE_ALL calls {@link FileSystem#closeAll()} which clears
     * the entire static cache, there is no need for a {@code finally} cleanup.
     */
    @Ignore(
            "CLOSE_ALL strategy calls FileSystem.closeAll() which clears the entire static Hadoop FS cache, potentially affecting other parallel tests")
    @Test
    public void testHadoopFsCleanup_closeAllStrategyCleanup() throws Exception {
        // wrapsSystemClassLoader=true skips cleanup by design; only meaningful for user CL
        org.junit.Assume.assumeFalse(wrapsSystemClassLoader);

        Configuration config = new Configuration();
        config.set(CoreOptions.HADOOP_FS_CLEANUP_STRATEGY, HadoopFsCleanupStrategy.CLOSE_ALL);

        BlobLibraryCacheManager mgr =
                new TestingBlobLibraryCacheManagerBuilder().setConfiguration(config).build();

        LibraryCacheManager.ClassLoaderLease lease =
                mgr.registerClassLoaderLease(new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
        ClassLoader cl =
                lease.getOrResolveClassLoader(Collections.emptyList(), Collections.emptyList())
                        .asClassLoader();

        FileSystem fs = createHadoopFsCacheEntry(cl, "close-all-test");
        assertTrue("fs should be in cache before release", isInHadoopFsCache(fs));

        // CLOSE_ALL: lease.release() calls FileSystem.closeAll() which removes fs
        lease.release();

        assertFalse("CLOSE_ALL strategy must remove fs from Hadoop cache", isInHadoopFsCache(fs));
    }

    /**
     * SELECTIVE strategy: only the FileSystem cache entry belonging to the released ClassLoader is
     * removed; the entry belonging to the other job's ClassLoader must be preserved.
     *
     * <p>Two jobs (cl1, cl2) each create a distinct FileSystem instance. After releasing job1's
     * lease the test verifies that fs1 is gone and fs2 is still present. The {@code finally} block
     * removes only the surviving fs2 (fs1 has already been removed by SELECTIVE cleanup).
     */
    @Test
    public void testHadoopFsCleanup_selectiveStrategyRemovesOnlyMatchingEntries() throws Exception {
        // wrapsSystemClassLoader=true skips cleanup by design; only meaningful for user CL
        org.junit.Assume.assumeFalse(wrapsSystemClassLoader);

        Configuration config = new Configuration();
        config.set(CoreOptions.HADOOP_FS_CLEANUP_STRATEGY, HadoopFsCleanupStrategy.SELECTIVE);

        BlobLibraryCacheManager mgr =
                new TestingBlobLibraryCacheManagerBuilder().setConfiguration(config).build();

        LibraryCacheManager.ClassLoaderLease lease1 =
                mgr.registerClassLoaderLease(new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
        LibraryCacheManager.ClassLoaderLease lease2 =
                mgr.registerClassLoaderLease(new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);

        ClassLoader cl1 =
                lease1.getOrResolveClassLoader(Collections.emptyList(), Collections.emptyList())
                        .asClassLoader();
        ClassLoader cl2 =
                lease2.getOrResolveClassLoader(Collections.emptyList(), Collections.emptyList())
                        .asClassLoader();

        // Each job gets its own FS entry; distinct host parts guarantee different Hadoop Cache keys
        FileSystem fs1 = createHadoopFsCacheEntry(cl1, "selective-job1");
        FileSystem fs2 = createHadoopFsCacheEntry(cl2, "selective-job2");
        try {
            assertTrue("fs1 should be in cache before release", isInHadoopFsCache(fs1));
            assertTrue("fs2 should be in cache before release", isInHadoopFsCache(fs2));

            // Release job1 – SELECTIVE must remove fs1 (associated with cl1) and keep fs2
            lease1.release();

            assertFalse(
                    "SELECTIVE must remove fs1 (job1 ClassLoader) from Hadoop cache",
                    isInHadoopFsCache(fs1));
            assertTrue(
                    "SELECTIVE must keep fs2 (job2 ClassLoader) in Hadoop cache",
                    isInHadoopFsCache(fs2));

            // Release job2 – SELECTIVE must now remove fs2
            lease2.release();

            assertFalse(
                    "SELECTIVE must remove fs2 after job2 lease is released",
                    isInHadoopFsCache(fs2));
        } finally {
            // fs1 already removed by lease1.release(); remove fs2 only if the test failed early
            removeFromHadoopFsCache(fs1);
            removeFromHadoopFsCache(fs2);
        }
    }

    /**
     * TM/JM shutdown path ({@code isShuttingDown=true}): the FileSystem instance created by this
     * test must still be in the cache after {@link BlobLibraryCacheManager#shutdown()}, because
     * shutdown skips FS cleanup. Uses the SELECTIVE strategy (which would clear the cache if
     * cleanup ran) to make the assertion meaningful. The {@code finally} block removes only this
     * test's own FS entry.
     */
    @Test
    public void testHadoopFsCleanup_shutdownSkipsFileSystemCleanup() throws Exception {
        Configuration config = new Configuration();
        config.set(CoreOptions.HADOOP_FS_CLEANUP_STRATEGY, HadoopFsCleanupStrategy.SELECTIVE);

        BlobLibraryCacheManager mgr =
                new TestingBlobLibraryCacheManagerBuilder().setConfiguration(config).build();

        LibraryCacheManager.ClassLoaderLease lease =
                mgr.registerClassLoaderLease(new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
        ClassLoader cl =
                lease.getOrResolveClassLoader(Collections.emptyList(), Collections.emptyList())
                        .asClassLoader();

        FileSystem fs = createHadoopFsCacheEntry(cl, "shutdown-test");
        try {
            assertTrue("fs should be in cache before shutdown", isInHadoopFsCache(fs));

            // shutdown() triggers releaseClassLoader(isShuttingDown=true) → cleanup must be skipped
            mgr.shutdown();

            assertTrue(
                    "FileSystem cache must NOT be cleared during TM/JM shutdown (isShuttingDown=true)",
                    isInHadoopFsCache(fs));
        } finally {
            removeFromHadoopFsCache(fs);
        }
    }

    /**
     * SELECTIVE strategy must not remove the FileSystem entry for a system ClassLoader-backed job,
     * since the system ClassLoader is shared and must never be cleaned up. The {@code finally}
     * block removes only this test's own FS entry.
     */
    @Test
    public void testHadoopFsCleanup_selectiveStrategySkipsSystemClassLoader() throws Exception {
        Configuration config = new Configuration();
        config.set(CoreOptions.HADOOP_FS_CLEANUP_STRATEGY, HadoopFsCleanupStrategy.SELECTIVE);

        // wrapsSystemClassLoader=true + empty libs → ClassLoader resolves to system CL
        BlobLibraryCacheManager mgr =
                new TestingBlobLibraryCacheManagerBuilder().setConfiguration(config).build();

        // Simulate a pre-existing FS entry associated with the system ClassLoader
        FileSystem systemFs =
                createHadoopFsCacheEntry(ClassLoader.getSystemClassLoader(), "system-cl-test");
        try {
            assertTrue("systemFs should be in cache before test", isInHadoopFsCache(systemFs));

            LibraryCacheManager.ClassLoaderLease lease =
                    mgr.registerClassLoaderLease(
                            new JobID(), JobGreyscaleUpgradeInfos.DEFAULT_VERSION);
            lease.getOrResolveClassLoader(Collections.emptyList(), Collections.emptyList());
            lease.release();

            assertTrue(
                    "SELECTIVE must not remove system ClassLoader entries",
                    isInHadoopFsCache(systemFs));
        } finally {
            removeFromHadoopFsCache(systemFs);
        }
    }
}
