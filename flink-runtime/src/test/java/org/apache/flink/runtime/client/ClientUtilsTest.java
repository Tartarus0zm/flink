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

package org.apache.flink.runtime.client;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.cache.DistributedCache;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.blob.BlobClient;
import org.apache.flink.runtime.blob.BlobServer;
import org.apache.flink.runtime.blob.PermanentBlobKey;
import org.apache.flink.runtime.blob.VoidBlobStore;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.util.TestLogger;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;

/** Tests for {@link ClientUtils}. */
public class ClientUtilsTest extends TestLogger {

    @ClassRule public static TemporaryFolder temporaryFolder = new TemporaryFolder();

    private static BlobServer blobServer = null;

    @BeforeClass
    public static void setup() throws IOException {
        Configuration config = new Configuration();
        blobServer = new BlobServer(config, temporaryFolder.newFolder(), new VoidBlobStore());
        blobServer.start();
    }

    @AfterClass
    public static void teardown() throws IOException {
        if (blobServer != null) {
            blobServer.close();
        }
    }

    @Test
    public void uploadAndSetUserJars() throws Exception {
        java.nio.file.Path tmpDir = temporaryFolder.newFolder().toPath();
        JobGraph jobGraph = JobGraphTestUtils.emptyJobGraph();

        Collection<Path> jars =
                Arrays.asList(
                        new Path(Files.createFile(tmpDir.resolve("jar1.jar")).toString()),
                        new Path(Files.createFile(tmpDir.resolve("jar2.jar")).toString()));

        jars.forEach(jobGraph::addJar);

        assertEquals(jars.size(), jobGraph.getUserJars().size());
        assertEquals(0, jobGraph.getUserJarBlobKeys().size());

        ClientUtils.extractAndUploadJobGraphFiles(
                jobGraph,
                () ->
                        new BlobClient(
                                new InetSocketAddress("localhost", blobServer.getPort()),
                                new Configuration()),
                new Configuration());

        assertEquals(jars.size(), jobGraph.getUserJars().size());
        assertEquals(jars.size(), jobGraph.getUserJarBlobKeys().size());
        assertEquals(jars.size(), jobGraph.getUserJarBlobKeys().stream().distinct().count());

        for (PermanentBlobKey blobKey : jobGraph.getUserJarBlobKeys()) {
            blobServer.getFile(jobGraph.getJobID(), blobKey);
        }
    }

    @Test
    public void uploadAndSetUserArtifacts() throws Exception {
        java.nio.file.Path tmpDir = temporaryFolder.newFolder().toPath();
        JobGraph jobGraph = JobGraphTestUtils.emptyJobGraph();

        Collection<DistributedCache.DistributedCacheEntry> localArtifacts =
                Arrays.asList(
                        new DistributedCache.DistributedCacheEntry(
                                Files.createFile(tmpDir.resolve("art1")).toString(), true, true),
                        new DistributedCache.DistributedCacheEntry(
                                Files.createFile(tmpDir.resolve("art2")).toString(), true, false),
                        new DistributedCache.DistributedCacheEntry(
                                Files.createFile(tmpDir.resolve("art3")).toString(), false, true),
                        new DistributedCache.DistributedCacheEntry(
                                Files.createFile(tmpDir.resolve("art4")).toString(), true, false));

        Collection<DistributedCache.DistributedCacheEntry> distributedArtifacts =
                Arrays.asList(
                        new DistributedCache.DistributedCacheEntry(
                                "hdfs://localhost:1234/test", true, false));

        for (DistributedCache.DistributedCacheEntry entry : localArtifacts) {
            jobGraph.addUserArtifact(entry.filePath, entry);
        }
        for (DistributedCache.DistributedCacheEntry entry : distributedArtifacts) {
            jobGraph.addUserArtifact(entry.filePath, entry);
        }

        final int totalNumArtifacts = localArtifacts.size() + distributedArtifacts.size();

        assertEquals(totalNumArtifacts, jobGraph.getUserArtifacts().size());
        assertEquals(
                0,
                jobGraph.getUserArtifacts().values().stream()
                        .filter(entry -> entry.blobKey != null)
                        .count());

        ClientUtils.extractAndUploadJobGraphFiles(
                jobGraph,
                () ->
                        new BlobClient(
                                new InetSocketAddress("localhost", blobServer.getPort()),
                                new Configuration()),
                new Configuration());

        assertEquals(totalNumArtifacts, jobGraph.getUserArtifacts().size());
        assertEquals(
                localArtifacts.size(),
                jobGraph.getUserArtifacts().values().stream()
                        .filter(entry -> entry.blobKey != null)
                        .count());
        assertEquals(
                distributedArtifacts.size(),
                jobGraph.getUserArtifacts().values().stream()
                        .filter(entry -> entry.blobKey == null)
                        .count());
        // 1 unique key for each local artifact, and null for distributed artifacts
        assertEquals(
                localArtifacts.size() + 1,
                jobGraph.getUserArtifacts().values().stream()
                        .map(entry -> entry.blobKey)
                        .distinct()
                        .count());
        for (DistributedCache.DistributedCacheEntry original : localArtifacts) {
            assertState(
                    original,
                    jobGraph.getUserArtifacts().get(original.filePath),
                    false,
                    jobGraph.getJobID());
        }
        for (DistributedCache.DistributedCacheEntry original : distributedArtifacts) {
            assertState(
                    original,
                    jobGraph.getUserArtifacts().get(original.filePath),
                    true,
                    jobGraph.getJobID());
        }
    }

    private static void assertState(
            DistributedCache.DistributedCacheEntry original,
            DistributedCache.DistributedCacheEntry actual,
            boolean isBlobKeyNull,
            JobID jobId)
            throws Exception {
        assertEquals(original.isZipped, actual.isZipped);
        assertEquals(original.isExecutable, actual.isExecutable);
        assertEquals(original.filePath, actual.filePath);
        assertEquals(isBlobKeyNull, actual.blobKey == null);
        if (!isBlobKeyNull) {
            blobServer.getFile(
                    jobId,
                    InstantiationUtil.<PermanentBlobKey>deserializeObject(
                            actual.blobKey, ClientUtilsTest.class.getClassLoader()));
        }
    }

    @Test
    public void testAddJobGraphPreUploadUserJars() throws Exception {
        java.nio.file.Path tmpDir = temporaryFolder.newFolder().toPath();
        JobGraph jobGraph = JobGraphTestUtils.emptyJobGraph();
        java.nio.file.Path jar1 = Files.createFile(tmpDir.resolve("jar1.jar@etag-123"));
        java.nio.file.Path jar2 = Files.createFile(tmpDir.resolve("jar2.jar@etag-321"));
        java.nio.file.Path jar3 = Files.createFile(tmpDir.resolve("jar3.jar"));
        java.nio.file.Path jar4 = Files.createFile(tmpDir.resolve("jar4.jar"));
        java.nio.file.Path jar5 = Files.createFile(tmpDir.resolve("jar5.jar"));
        Collection<Path> preUploadJars =
                Arrays.asList(new Path(jar1.toString()), new Path(jar2.toString()));
        Collection<Path> uploadJars =
                Arrays.asList(
                        new Path(jar3.toString()),
                        new Path(jar4.toString()),
                        new Path(jar5.toString()));
        Configuration configuration = new Configuration();
        configuration.setString(DeploymentOptions.INTERNAL_TARGET, "kubernetes-application");
        configuration.set(
                PipelineOptions.JOB_BLOB_JARS,
                preUploadJars.stream().map(Path::toString).collect(Collectors.toList()));

        uploadJars.forEach(jobGraph::addJar);

        assertEquals(uploadJars.size(), jobGraph.getUserJars().size());
        assertEquals(0, jobGraph.getUserJarBlobKeys().size());

        List<String> preUploadUserJars = ClientUtils.getPreUploadUserJars(configuration);
        ClientUtils.addJobGraphPreUploadUserJars(jobGraph, preUploadUserJars, configuration, null);
        ClientUtils.extractAndUploadJobGraphFiles(
                jobGraph,
                () ->
                        new BlobClient(
                                new InetSocketAddress("localhost", blobServer.getPort()),
                                new Configuration()),
                configuration);

        assertEquals(uploadJars.size(), jobGraph.getUserJars().size());
        assertEquals(preUploadUserJars.size(), jobGraph.getUserJarBlobKeys().size());
    }

    @Test
    public void testExtractUserJarsFromConfig() {
        final Configuration config = new Configuration();
        List<String> listJars =
                Arrays.asList(
                        "http://path/to/a.jar", "hdfs://path/to/b.jar", "viewfs://path/to/c.jar");
        List<String> listJarsAndChecksum =
                Arrays.asList(
                        "http://path/to/a.jar@etag-123123",
                        "hdfs://path/to/b.jar",
                        "viewfs://path/to/c.jar@etag-asdfa12");
        config.set(TaskManagerOptions.HDFS_JARS, listJarsAndChecksum);
        List<String> userJars = ClientUtils.extractUserJarsFromConfig(config);
        assertThat(userJars).isEqualTo(listJars);
    }
}
