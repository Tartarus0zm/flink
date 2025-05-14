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
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.CacheAgentOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.blob.BlobClient;
import org.apache.flink.runtime.blob.BlobKey;
import org.apache.flink.runtime.blob.CacheAgentBlobKey;
import org.apache.flink.runtime.blob.PermanentBlobKey;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.KubernetesCommonUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.function.SupplierWithException;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;

import java.io.File;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.flink.configuration.TaskManagerOptions.DOWNLOAD_FILE_DIR;
import static org.apache.flink.util.Preconditions.checkNotNull;

/** Contains utility methods for clients. */
public enum ClientUtils {
    ;

    /**
     * Extracts all files required for the execution from the given {@link JobGraph} and uploads
     * them using the {@link BlobClient} from the given {@link Supplier}.
     *
     * @param jobGraph jobgraph requiring files
     * @param clientSupplier supplier of blob client to upload files with
     * @param configuration
     * @throws FlinkException if the upload fails
     */
    public static void extractAndUploadJobGraphFiles(
            JobGraph jobGraph,
            SupplierWithException<BlobClient, IOException> clientSupplier,
            Configuration configuration)
            throws FlinkException {
        List<Path> userJars =
                CollectionUtil.isNullOrEmpty(getPreUploadUserJars(configuration))
                        ? jobGraph.getUserJars()
                        : Collections.emptyList();
        Collection<Tuple2<String, Path>> userArtifacts =
                jobGraph.getUserArtifacts().entrySet().stream()
                        .map(
                                entry ->
                                        Tuple2.of(
                                                entry.getKey(),
                                                new Path(entry.getValue().filePath)))
                        .collect(Collectors.toList());

        uploadJobGraphFiles(jobGraph, userJars, userArtifacts, clientSupplier);
    }

    /**
     * Uploads the given jars and artifacts required for the execution of the given {@link JobGraph}
     * using the {@link BlobClient} from the given {@link Supplier}.
     *
     * @param jobGraph jobgraph requiring files
     * @param userJars jars to upload
     * @param userArtifacts artifacts to upload
     * @param clientSupplier supplier of blob client to upload files with
     * @throws FlinkException if the upload fails
     */
    public static void uploadJobGraphFiles(
            JobGraph jobGraph,
            Collection<Path> userJars,
            Collection<Tuple2<String, org.apache.flink.core.fs.Path>> userArtifacts,
            SupplierWithException<BlobClient, IOException> clientSupplier)
            throws FlinkException {
        if (!userJars.isEmpty() || !userArtifacts.isEmpty()) {
            try (BlobClient client = clientSupplier.get()) {
                uploadAndSetUserJars(jobGraph, userJars, client);
                uploadAndSetUserArtifacts(jobGraph, userArtifacts, client);
            } catch (IOException ioe) {
                throw new FlinkException("Could not upload job files.", ioe);
            }
        }
        jobGraph.writeUserArtifactEntriesToConfiguration();
    }

    /**
     * Uploads the given user jars using the given {@link BlobClient}, and sets the appropriate
     * blobkeys on the given {@link JobGraph}.
     *
     * @param jobGraph jobgraph requiring user jars
     * @param userJars jars to upload
     * @param blobClient client to upload jars with
     * @throws IOException if the upload fails
     */
    private static void uploadAndSetUserJars(
            JobGraph jobGraph, Collection<Path> userJars, BlobClient blobClient)
            throws IOException {
        Collection<PermanentBlobKey> blobKeys =
                uploadUserJars(jobGraph.getJobID(), userJars, blobClient);
        setUserJarBlobKeys(blobKeys, jobGraph);
    }

    private static Collection<PermanentBlobKey> uploadUserJars(
            JobID jobId, Collection<Path> userJars, BlobClient blobClient) throws IOException {
        Collection<PermanentBlobKey> blobKeys = new ArrayList<>(userJars.size());
        for (Path jar : userJars) {
            final PermanentBlobKey blobKey = blobClient.uploadFile(jobId, jar);
            blobKeys.add(blobKey);
        }
        return blobKeys;
    }

    private static void setUserJarBlobKeys(
            Collection<PermanentBlobKey> blobKeys, JobGraph jobGraph) {
        blobKeys.forEach(jobGraph::addUserJarBlobKey);
    }

    /**
     * Uploads the given user artifacts using the given {@link BlobClient}, and sets the appropriate
     * blobkeys on the given {@link JobGraph}.
     *
     * @param jobGraph jobgraph requiring user artifacts
     * @param artifactPaths artifacts to upload
     * @param blobClient client to upload artifacts with
     * @throws IOException if the upload fails
     */
    private static void uploadAndSetUserArtifacts(
            JobGraph jobGraph,
            Collection<Tuple2<String, Path>> artifactPaths,
            BlobClient blobClient)
            throws IOException {
        Collection<Tuple2<String, PermanentBlobKey>> blobKeys =
                uploadUserArtifacts(jobGraph.getJobID(), artifactPaths, blobClient);
        setUserArtifactBlobKeys(jobGraph, blobKeys);
    }

    private static Collection<Tuple2<String, PermanentBlobKey>> uploadUserArtifacts(
            JobID jobID, Collection<Tuple2<String, Path>> userArtifacts, BlobClient blobClient)
            throws IOException {
        Collection<Tuple2<String, PermanentBlobKey>> blobKeys =
                new ArrayList<>(userArtifacts.size());
        for (Tuple2<String, Path> userArtifact : userArtifacts) {
            // only upload local files
            if (!userArtifact.f1.getFileSystem().isDistributedFS()) {
                final PermanentBlobKey blobKey = blobClient.uploadFile(jobID, userArtifact.f1);
                blobKeys.add(Tuple2.of(userArtifact.f0, blobKey));
            }
        }
        return blobKeys;
    }

    private static void setUserArtifactBlobKeys(
            JobGraph jobGraph, Collection<Tuple2<String, PermanentBlobKey>> blobKeys)
            throws IOException {
        for (Tuple2<String, PermanentBlobKey> blobKey : blobKeys) {
            jobGraph.setUserArtifactBlobKey(blobKey.f0, blobKey.f1);
        }
    }

    public static void addJobGraphPreUploadUserJars(
            JobGraph jobGraph,
            Collection<String> preUploadFiles,
            Configuration configuration,
            Logger log) {
        if (preUploadFiles == null
                || !KubernetesCommonUtils.isKubernetesExecutionMode(configuration)) {
            return;
        }

        Collection<PermanentBlobKey> blobKeys = new ArrayList<>(preUploadFiles.size());
        preUploadFiles.forEach(
                pathAndChecksum -> {
                    BlobKey blobKey =
                            CacheAgentUtils.extractCacheAgentBlobKey(
                                    pathAndChecksum, configuration);
                    blobKeys.add((PermanentBlobKey) blobKey);
                    if (log != null) {
                        log.info(
                                "Skip upload file {} to blob server instead add upload key {} directly",
                                pathAndChecksum,
                                blobKey);
                    }
                });

        Preconditions.checkArgument(
                blobKeys.size() == preUploadFiles.size(),
                "The pre upload files size not equals to cache-agent blob keys");

        setUserJarBlobKeys(blobKeys, jobGraph);
    }

    public static List<String> getPreUploadUserJars(Configuration configuration) {
        List<String> userBlobJars = null;
        if (KubernetesCommonUtils.isKubernetesExecutionMode(configuration)) {
            if (configuration.getBoolean(CacheAgentOptions.BLOB_ENABLE)) {
                userBlobJars = configuration.get(PipelineOptions.JOB_BLOB_JARS);
            } else {
                userBlobJars = configuration.get(PipelineOptions.JOB_HDFS_JARS);
            }
        }
        return (userBlobJars == null) ? Collections.emptyList() : userBlobJars;
    }

    public static List<String> extractUserJarsFromConfig(Configuration configuration) {
        return getUserArtifactsFromConfig(configuration).stream()
                .map(ClientUtils::extractUserJarsFromArtifact)
                .collect(Collectors.toList());
    }

    public static List<String> getUserArtifactsFromConfig(Configuration configuration) {
        List<String> userArtifacts =
                configuration.get(
                        CacheAgentUtils.isEnableKwaiBlobStore(configuration)
                                ? TaskManagerOptions.BLOB_JARS
                                : TaskManagerOptions.HDFS_JARS);

        if (userArtifacts == null) {
            return Collections.emptyList();
        }
        return userArtifacts;
    }

    public static String extractUserJarsFromArtifact(String artifact) {
        checkNotNull(artifact);
        String[] splits = artifact.split(BlobKey.BLOB_FILE_NAME_SPLITTER);
        return splits[0];
    }

    public static List<String> checkAndDownloadUserArtifacts(
            List<String> userArtifacts, Configuration configuration, Logger log) {
        if (userArtifacts == null || userArtifacts.isEmpty()) {
            return userArtifacts;
        }

        File parentDir = new File(System.getenv("PWD") + "/" + DOWNLOAD_FILE_DIR);
        if (!parentDir.exists()) {
            Preconditions.checkState(parentDir.mkdirs() || parentDir.exists());
        }

        return KubernetesCommonUtils.isKubernetesExecutionMode(configuration)
                ? getFileFromCacheAgent(userArtifacts, parentDir, configuration)
                : getFileFromLocal(userArtifacts, parentDir, log);
    }

    private static List<String> getFileFromLocal(
            List<String> userArtifacts, File parentDir, Logger log) {
        List<String> artifacts;
        if (userArtifacts == null || userArtifacts.isEmpty()) {
            artifacts = Collections.emptyList();
        } else {
            artifacts =
                    userArtifacts.stream()
                            .map(
                                    userArtifact -> {
                                        String remoteFile =
                                                ClientUtils.extractUserJarsFromArtifact(
                                                        userArtifact);
                                        File localfile =
                                                new File(parentDir, new File(remoteFile).getName());
                                        if (!localfile.exists()) {
                                            log.error(
                                                    "Failed to get file {} from local for remote file {}",
                                                    localfile,
                                                    remoteFile);
                                            throw new RuntimeException(
                                                    String.format(
                                                            "Failed to get file %s from local for remote file %s",
                                                            localfile, remoteFile));
                                        }

                                        return localfile.getAbsolutePath();
                                    })
                            .collect(Collectors.toList());
        }

        return artifacts;
    }

    private static List<String> getFileFromCacheAgent(
            List<String> userArtifacts, File parentDir, Configuration configuration) {
        Preconditions.checkState(KubernetesCommonUtils.isKubernetesExecutionMode(configuration));

        CacheAgentClient cacheAgentClient = CacheAgentClient.getCacheAgentClient(configuration);
        List<String> artifacts;
        if (userArtifacts == null || userArtifacts.isEmpty()) {
            artifacts = Collections.emptyList();
        } else {
            artifacts =
                    userArtifacts.stream()
                            .map(
                                    userArtifact -> {
                                        BlobKey blobKey =
                                                CacheAgentUtils.extractCacheAgentBlobKey(
                                                        userArtifact, configuration);
                                        File localfile =
                                                new File(parentDir + "/" + blobKey.getFileName());

                                        if (!localfile.exists()) {
                                            cacheAgentClient.getFileFromCacheAgent(
                                                    localfile, (CacheAgentBlobKey) blobKey);
                                        }

                                        return localfile.getAbsolutePath();
                                    })
                            .collect(Collectors.toList());
        }

        return artifacts;
    }

    public static List<URL> addUserArtifactsToClasspath(List<String> userArtifacts, Logger log) {
        if (userArtifacts == null || userArtifacts.isEmpty()) {
            return new ArrayList<>();
        }
        List<URL> userArtifactsClasspath = new ArrayList<>();
        for (String filePath : userArtifacts) {
            if (StringUtils.isEmpty(filePath)) {
                continue;
            }

            try {
                File localFile = new File(filePath);
                if (localFile.isFile() && localFile.exists()) {
                    userArtifactsClasspath.add(localFile.toURI().toURL());
                    log.info("Add user artifact: {}, url: {}", filePath, localFile.toURI().toURL());
                } else {
                    log.warn("{} is not a file or doesn't exist", filePath);
                }
            } catch (MalformedURLException e) {
                log.error("Local file can't cast to URL file: {}", filePath);
                throw new IllegalArgumentException("Invalid URL", e);
            }
        }
        return userArtifactsClasspath;
    }
}
