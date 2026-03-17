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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.ConfigConstants;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.blob.BlobClient;
import org.apache.flink.runtime.blob.BlobKey;
import org.apache.flink.runtime.blob.CacheAgentBlobKey;
import org.apache.flink.runtime.blob.PermanentBlobKey;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.FileUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.KubernetesCommonUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.function.SupplierWithException;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.flink.configuration.ConfigConstants.ENV_FLINK_HOME_DIR;
import static org.apache.flink.configuration.ConfigConstants.ENV_FLINK_OPT_DIR;
import static org.apache.flink.configuration.TaskManagerOptions.DOWNLOAD_FILE_DIR;
import static org.apache.flink.util.Preconditions.checkNotNull;

/** Contains utility methods for clients. */
public enum ClientUtils {
    ;

    public static final String APP_DIR =
            Optional.ofNullable(System.getenv(ConfigConstants.ENV_LOCAL_DIRS)).orElse("");
    public static final String WORKING_DIR =
            Optional.ofNullable(System.getenv(ConfigConstants.ENV_PWD)).orElse("");
    public static final String USER_JARS_DIR = WORKING_DIR + "/" + DOWNLOAD_FILE_DIR;
    private static final Logger LOG = LoggerFactory.getLogger(ClientUtils.class);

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
        if (CollectionUtil.isNullOrEmpty(preUploadFiles)
                || configuration.getBoolean(
                        PipelineOptions.APPLICATION_CLASSPATH_USER_ARTIFACTS_ENABLED)) {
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
        List<String> userBlobJars;
        if (CacheAgentUtils.isEnableKwaiBlobStore(configuration)) {
            userBlobJars = configuration.get(PipelineOptions.JOB_BLOB_JARS);
        } else {
            userBlobJars = configuration.get(PipelineOptions.JOB_HDFS_JARS);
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

        if (userArtifacts == null || userArtifacts.isEmpty()) {
            return Collections.emptyList();
        }

        return completePathSchemes(userArtifacts);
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

        File parentDir = new File(USER_JARS_DIR);
        if (!parentDir.exists()) {
            Preconditions.checkState(parentDir.mkdirs() || parentDir.exists());
        }

        return KubernetesCommonUtils.isKubernetesExecutionMode(configuration)
                ? getFileFromCacheAgent(userArtifacts, parentDir, configuration)
                : getFileFromLocalOrRemote(userArtifacts, parentDir, log);
    }

    private static List<String> getFileFromLocalOrRemote(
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
                                        try {
                                            if (!localfile.exists()) {
                                                boolean exists =
                                                        getFileFromLocalDir(
                                                                localfile,
                                                                localfile.getName(),
                                                                log);
                                                if (!exists) {
                                                    getFileFromBlobPath(remoteFile, localfile, log);
                                                }
                                            }
                                        } catch (IOException e) {
                                            throw new RuntimeException(
                                                    "Get file from local and remote failed, file: "
                                                            + remoteFile,
                                                    e);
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

    public static List<URL> transformLocalFile2URLIfExist(List<String> userArtifacts, Logger log) {
        if (userArtifacts == null || userArtifacts.isEmpty()) {
            return Collections.emptyList();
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

    /**
     * Get file from local app dir and working dir.
     *
     * @param toFile the file to be got.
     * @param fileName the file name to find.
     * @return whether the file is got from local dir.
     */
    public static boolean getFileFromLocalDir(File toFile, String fileName, Logger log) {
        if (toFile.exists()) {
            log.info("Other task already download file {}", toFile.getAbsoluteFile());
            return true;
        } else if (!toFile.getParentFile().exists()) {
            Preconditions.checkState(
                    toFile.getParentFile().mkdirs() || toFile.getParentFile().exists());
        }

        try {
            // First. Get file from working dir.
            // Second. Then get file from app dir.
            // Third. Then get file from user jar dir.
            if (tryFindFile(toFile, new File(WORKING_DIR, fileName), log)
                    || tryFindFile(toFile, new File(APP_DIR, fileName), log)
                    || tryFindFile(toFile, new File(USER_JARS_DIR, fileName), log)) {
                log.info("Get file {} from local dir successfully", fileName);
                return true;
            }
        } catch (IOException e) {
            log.error(
                    "Failed to get file {} from local dir for exception: ",
                    toFile.getAbsoluteFile(),
                    e);
        }
        log.warn(
                "Failed to find filename {} from local dir for file {}",
                fileName,
                toFile.getAbsoluteFile());
        return false;
    }

    private static boolean tryFindFile(File toFile, File file, Logger log) throws IOException {
        if (file.exists()) {
            try {
                log.info("Get the blob file {} from dir {}", toFile, file.getParent());
                Files.createSymbolicLink(toFile.toPath(), file.toPath());
                return toFile.exists();
            } catch (FileAlreadyExistsException ignored) {
                log.info("The blob file {} already exists in local dir", toFile);
                return true;
            }
        }
        return false;
    }

    public static boolean getFileFromBlobPath(String fromBlobPath, File toFile, Logger log)
            throws IOException {
        checkNotNull(fromBlobPath, "Blob path");
        checkNotNull(toFile, "File");

        if (toFile.exists()) {
            log.info("Other task already download file {}", toFile.getAbsoluteFile());
            return true;
        } else if (!toFile.getParentFile().exists()) {
            Preconditions.checkState(
                    toFile.getParentFile().mkdirs() || toFile.getParentFile().exists());
        }

        final Path fromPath = new Path(fromBlobPath);
        FileSystem fileSystem = fromPath.getFileSystem();
        if (!fileSystem.exists(fromPath)) {
            log.error("The blob file {} does not exist", fromBlobPath);
            return false;
        }

        FileUtils.copy(fromPath, Path.fromLocalFile(toFile), true);
        if (toFile.exists()) {
            log.info("Get the blob file {} from {} success", toFile, fromBlobPath);
            return true;
        }

        log.error("Failed to get file {} from {}", toFile, fromBlobPath);
        return false;
    }

    public static List<URL> getUserArtifactsURLFromConfig(Configuration configuration, Logger log) {
        if (configuration.getBoolean(
                PipelineOptions.APPLICATION_CLASSPATH_USER_ARTIFACTS_ENABLED)) {
            log.info("Using user artifacts from application classpath");
            return Collections.emptyList();
        }

        List<String> userArtifacts = getUserArtifactsFromConfig(configuration);

        log.info("Prepare the user custom artifacts {}", userArtifacts);
        List<String> localArtifacts =
                checkAndDownloadUserArtifacts(userArtifacts, configuration, log);
        return transformLocalFile2URLIfExist(localArtifacts, log);
    }

    public static String getFlinkHome() {
        final String flinkHome;
        if (System.getenv(ENV_FLINK_HOME_DIR) != null) {
            flinkHome = System.getenv(ENV_FLINK_HOME_DIR);
        } else if (System.getenv(ENV_FLINK_OPT_DIR) != null) {
            flinkHome = new File(System.getenv(ENV_FLINK_OPT_DIR)).getParent();
        } else {
            flinkHome = org.apache.hadoop.fs.Path.CUR_DIR;
        }
        return flinkHome;
    }

    public static List<URL> prepareInternalClasspath(
            List<String> internalArtifacts, Configuration configuration) throws IOException {
        LOG.info("Prepare the internal artifacts {} to classpath", internalArtifacts);

        String flinkHome = getFlinkHome();
        boolean usingClasspath =
                configuration.getBoolean(
                        PipelineOptions.APPLICATION_CLASSPATH_USER_ARTIFACTS_ENABLED);
        if (CollectionUtil.isNullOrEmpty(internalArtifacts)
                || StringUtils.isBlank(flinkHome)
                || usingClasspath) {
            LOG.warn(
                    "FLINK_HOME not set or using application classpath {}, please ensure it's run on test, k8s environment must have it.",
                    usingClasspath);
            return Collections.emptyList();
        }

        List<URL> resultClasspaths = new ArrayList<>();
        for (String path :
                FileUtils.getFilesFromLocal(
                        internalArtifacts.stream()
                                .map(artifact -> flinkHome + "/" + artifact)
                                .collect(Collectors.toList()))) {
            resultClasspaths.add(new File(path).toURI().toURL());
        }
        return resultClasspaths;
    }

    /**
     * Normalizes paths in the {@link TaskManagerOptions#HDFS_JARS} configuration by ensuring each
     * path has a filesystem scheme. For paths without a scheme (e.g. {@code /user/hdfs/a.jar}), the
     * default scheme is obtained from Hadoop's {@code fs.defaultFS} in {@code core-site.xml} and
     * prepended.
     *
     * <p>The normalized paths are written back to the configuration, so all subsequent reads will
     * get the corrected values. This method is idempotent — paths that already have a scheme are
     * left unchanged.
     *
     * <p>Should be called at ClusterClientFactory / ClusterEntrypoint / TaskManagerRunner entry
     * points.
     *
     * @param configuration Flink configuration (will be modified in place)
     */
    public static void normalizeUserHdfsJarsPaths(Configuration configuration) {
        if (CacheAgentUtils.isEnableKwaiBlobStore(configuration)) {
            return;
        }

        List<String> userArtifacts = configuration.get(TaskManagerOptions.HDFS_JARS);
        if (userArtifacts == null || userArtifacts.isEmpty()) {
            return;
        }

        List<String> normalizedArtifacts = completePathSchemes(userArtifacts);
        if (normalizedArtifacts != userArtifacts) {
            configuration.set(TaskManagerOptions.HDFS_JARS, normalizedArtifacts);
            LOG.info(
                    "Normalized {} paths: {} -> {}",
                    TaskManagerOptions.HDFS_JARS.key(),
                    userArtifacts,
                    normalizedArtifacts);
        } else if (userArtifacts.stream().anyMatch(ClientUtils::isMissingScheme)) {
            // Paths need scheme completion but no Hadoop default scheme is available
            LOG.warn(
                    "Some paths in '{}' have no scheme (e.g. '/user/hdfs/a.jar'), "
                            + "but Hadoop fs.defaultFS is not configured or is local filesystem. "
                            + "Please provide full URI with scheme "
                            + "like 'viewfs://cluster/user/hdfs/a.jar'.",
                    TaskManagerOptions.HDFS_JARS.key());
        }
    }

    /**
     * Completes filesystem scheme for paths that are missing one. Returns the original list (same
     * reference) if no path needs completion or no default scheme is available; returns a new list
     * with completed paths otherwise.
     *
     * <p>The default scheme is obtained once from Hadoop's {@code fs.defaultFS} before iterating
     * over the paths.
     */
    private static List<String> completePathSchemes(List<String> artifacts) {
        if (!artifacts.stream().anyMatch(ClientUtils::isMissingScheme)) {
            return artifacts;
        }

        String defaultSchemePrefix = getHadoopDefaultSchemePrefix();
        if (defaultSchemePrefix == null) {
            return artifacts;
        }

        return artifacts.stream()
                .map(artifact -> ensureScheme(artifact, defaultSchemePrefix))
                .collect(Collectors.toList());
    }

    /**
     * Checks whether an artifact path (possibly with a {@code @checksum} suffix) is missing a
     * filesystem scheme.
     */
    private static boolean isMissingScheme(String artifact) {
        if (StringUtils.isEmpty(artifact)) {
            return false;
        }
        String path = extractUserJarsFromArtifact(artifact);
        try {
            URI uri = new Path(path).toUri();
            return uri.getScheme() == null;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Ensures the given artifact path has a filesystem scheme. If the path already has a scheme, it
     * is returned unchanged. Otherwise, the provided {@code defaultSchemePrefix} is prepended.
     *
     * <p>Handles {@code @checksum} suffixes correctly by using {@link
     * #extractUserJarsFromArtifact(String)} to split the path.
     *
     * @param artifact the original path, possibly with an {@code @checksum} suffix
     * @param defaultSchemePrefix the default scheme prefix, e.g. {@code "viewfs://hadoop-test"}
     *     (without trailing slash)
     * @return the path with scheme
     */
    @VisibleForTesting
    static String ensureScheme(String artifact, String defaultSchemePrefix) {
        if (StringUtils.isEmpty(artifact)) {
            return artifact;
        }

        String path = extractUserJarsFromArtifact(artifact);
        String suffix = artifact.substring(path.length());

        try {
            URI uri = new Path(path).toUri();
            if (uri.getScheme() != null) {
                return artifact;
            }
        } catch (Exception e) {
            LOG.warn("Failed to parse path: {}, skip scheme completion", path, e);
            return artifact;
        }

        return defaultSchemePrefix + path + suffix;
    }

    /**
     * Gets the default filesystem scheme prefix from Hadoop's {@code core-site.xml}.
     *
     * <p>{@code new org.apache.hadoop.conf.Configuration()} auto-loads {@code core-site.xml} from
     * the classpath. This is pure Hadoop behavior and does not depend on Flink's {@code
     * FileSystem.initialize()}.
     *
     * <p>Note: Flink provides {@code HadoopUtils#getHadoopConfiguration} for loading Hadoop config
     * with full Flink integration (HADOOP_HOME, HADOOP_CONF_DIR, flink.hadoop.* prefixed keys,
     * etc.). Here we directly use {@code new Configuration()} which auto-loads {@code
     * core-site.xml} — this is sufficient because we only need the default filesystem scheme
     * ({@code fs.defaultFS}) available on the cluster (e.g. YARN NM), no need for the full Flink
     * Hadoop config integration for now.
     *
     * <p>No caching — this method is called infrequently (once per job submission).
     *
     * @return the scheme prefix (e.g. {@code "viewfs://hadoop-test"}), or {@code null} if Hadoop is
     *     not configured or defaults to the local filesystem
     */
    @VisibleForTesting
    static String getHadoopDefaultSchemePrefix() {
        try {
            // Here we directly use {@code new Configuration()} which auto-loads {@code
            // core-site.xml} — this is sufficient because we only need the default filesystem
            // scheme ({@code fs.defaultFS}) available on the cluster (e.g. YARN NM)
            org.apache.hadoop.conf.Configuration hadoopConf =
                    new org.apache.hadoop.conf.Configuration();
            URI defaultUri = org.apache.hadoop.fs.FileSystem.getDefaultUri(hadoopConf);
            if (defaultUri != null
                    && defaultUri.getScheme() != null
                    && !"file".equals(defaultUri.getScheme())) {
                String prefix = defaultUri.getScheme() + "://";
                if (defaultUri.getAuthority() != null) {
                    prefix += defaultUri.getAuthority();
                }
                return prefix;
            }
        } catch (Exception e) {
            LOG.warn("Failed to get Hadoop default filesystem URI", e);
        }
        return null;
    }
}
