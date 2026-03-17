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
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.core.fs.hadoop.HadoopFsCleanupStrategy;
import org.apache.flink.runtime.blob.PermanentBlobKey;
import org.apache.flink.runtime.blob.PermanentBlobService;
import org.apache.flink.runtime.rpc.FatalErrorHandler;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.FlinkUserCodeClassLoader;
import org.apache.flink.util.FlinkUserCodeClassLoaders;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.UserCodeClassLoader;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.type.TypeFactory;

import org.apache.hadoop.fs.FileSystem;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Provides facilities to download a set of libraries (typically JAR files) for a job from a {@link
 * PermanentBlobService} and create a class loader with references to them.
 */
@ThreadSafe
public class BlobLibraryCacheManager implements LibraryCacheManager {

    private static final Logger LOG = LoggerFactory.getLogger(BlobLibraryCacheManager.class);

    // --------------------------------------------------------------------------------------------

    /** The global lock to synchronize operations. */
    private final Object lockObject = new Object();

    /** Registered entries per job. */
    @GuardedBy("lockObject")
    private final Map<Tuple2<JobID, String>, LibraryCacheEntry> cacheEntries = new HashMap<>();

    /** The blob service to download libraries. */
    @GuardedBy("lockObject")
    private final PermanentBlobService blobService;

    private final ClassLoaderFactory classLoaderFactory;

    /** If true, it will use system class loader when the jars and classpaths of job are empty. */
    private final boolean wrapsSystemClassLoader;

    /** Flink configuration for reading cleanup settings. */
    private final Configuration flinkConfiguration;

    // --------------------------------------------------------------------------------------------

    public BlobLibraryCacheManager(
            PermanentBlobService blobService,
            ClassLoaderFactory classLoaderFactory,
            boolean wrapsSystemClassLoader,
            Configuration flinkConfiguration) {
        this.blobService = checkNotNull(blobService);
        this.classLoaderFactory = checkNotNull(classLoaderFactory);
        this.wrapsSystemClassLoader = wrapsSystemClassLoader;
        this.flinkConfiguration = checkNotNull(flinkConfiguration);
    }

    @Override
    public ClassLoaderLease registerClassLoaderLease(JobID jobId, String version) {
        synchronized (lockObject) {
            return cacheEntries
                    .computeIfAbsent(
                            Tuple2.of(jobId, version),
                            ignore -> new LibraryCacheEntry(jobId, version))
                    .obtainLease();
        }
    }

    /**
     * Gets the number of tasks holding {@link ClassLoader} references for the given job.
     *
     * @param jobId ID of a job
     * @return number of reference holders
     */
    int getNumberOfReferenceHolders(JobID jobId, String version) {
        synchronized (lockObject) {
            LibraryCacheEntry entry = cacheEntries.get(Tuple2.of(jobId, version));
            return entry == null ? 0 : entry.getReferenceCount();
        }
    }

    /**
     * Returns the number of registered jobs that this library cache manager handles.
     *
     * @return number of jobs (irrespective of the actual number of tasks per job)
     */
    int getNumberOfManagedJobs() {
        synchronized (lockObject) {
            return cacheEntries.keySet().stream()
                    .map(x -> x.f0)
                    .distinct()
                    .collect(Collectors.toList())
                    .size();
        }
    }

    @Override
    public void shutdown() {
        synchronized (lockObject) {
            for (LibraryCacheEntry entry : cacheEntries.values()) {
                // shutdown() is triggered by TM/JM onStop → skip Hadoop FS cleanup
                entry.releaseClassLoader(true);
            }

            cacheEntries.clear();
        }
    }

    // --------------------------------------------------------------------------------------------

    @FunctionalInterface
    public interface ClassLoaderFactory {
        URLClassLoader createClassLoader(URL[] libraryURLs);
    }

    private static final class DefaultClassLoaderFactory implements ClassLoaderFactory {

        /** The resolve order to use when creating a {@link ClassLoader}. */
        private final FlinkUserCodeClassLoaders.ResolveOrder classLoaderResolveOrder;

        /**
         * List of patterns for classes that should always be resolved from the parent ClassLoader,
         * if possible.
         */
        private final String[] alwaysParentFirstPatterns;

        /** Class loading exception handler. */
        private final Consumer<Throwable> classLoadingExceptionHandler;

        /** Test if classloader is used outside of job. */
        private final boolean checkClassLoaderLeak;

        private DefaultClassLoaderFactory(
                FlinkUserCodeClassLoaders.ResolveOrder classLoaderResolveOrder,
                String[] alwaysParentFirstPatterns,
                Consumer<Throwable> classLoadingExceptionHandler,
                boolean checkClassLoaderLeak) {
            this.classLoaderResolveOrder = classLoaderResolveOrder;
            this.alwaysParentFirstPatterns = alwaysParentFirstPatterns;
            this.classLoadingExceptionHandler = classLoadingExceptionHandler;
            this.checkClassLoaderLeak = checkClassLoaderLeak;
        }

        @Override
        public URLClassLoader createClassLoader(URL[] libraryURLs) {
            return FlinkUserCodeClassLoaders.create(
                    classLoaderResolveOrder,
                    libraryURLs,
                    FlinkUserCodeClassLoaders.class.getClassLoader(),
                    alwaysParentFirstPatterns,
                    classLoadingExceptionHandler,
                    checkClassLoaderLeak);
        }
    }

    public static ClassLoaderFactory defaultClassLoaderFactory(
            FlinkUserCodeClassLoaders.ResolveOrder classLoaderResolveOrder,
            String[] alwaysParentFirstPatterns,
            @Nullable FatalErrorHandler fatalErrorHandlerJvmMetaspaceOomError,
            boolean checkClassLoaderLeak) {
        return new DefaultClassLoaderFactory(
                classLoaderResolveOrder,
                alwaysParentFirstPatterns,
                createClassLoadingExceptionHandler(fatalErrorHandlerJvmMetaspaceOomError),
                checkClassLoaderLeak);
    }

    private static Consumer<Throwable> createClassLoadingExceptionHandler(
            @Nullable FatalErrorHandler fatalErrorHandlerJvmMetaspaceOomError) {
        return fatalErrorHandlerJvmMetaspaceOomError != null
                ? classLoadingException -> {
                    if (ExceptionUtils.isMetaspaceOutOfMemoryError(classLoadingException)) {
                        fatalErrorHandlerJvmMetaspaceOomError.onFatalError(classLoadingException);
                    }
                }
                : FlinkUserCodeClassLoader.NOOP_EXCEPTION_HANDLER;
    }

    // --------------------------------------------------------------------------------------------

    private final class LibraryCacheEntry {
        private final JobID jobId;
        private final String version;

        @GuardedBy("lockObject")
        private int referenceCount;

        @GuardedBy("lockObject")
        @Nullable
        private ResolvedClassLoader resolvedClassLoader;

        @GuardedBy("lockObject")
        private boolean isReleased;

        private LibraryCacheEntry(JobID jobId, String version) {
            this.jobId = jobId;
            this.version = version;
            referenceCount = 0;
            this.resolvedClassLoader = null;
            this.isReleased = false;
        }

        private UserCodeClassLoader getOrResolveClassLoader(
                Collection<PermanentBlobKey> libraries, Collection<URL> classPaths)
                throws IOException {
            synchronized (lockObject) {
                verifyIsNotReleased();

                if (resolvedClassLoader == null) {
                    boolean systemClassLoader =
                            wrapsSystemClassLoader && libraries.isEmpty() && classPaths.isEmpty();
                    resolvedClassLoader =
                            new ResolvedClassLoader(
                                    systemClassLoader
                                            ? ClassLoader.getSystemClassLoader()
                                            : createUserCodeClassLoader(
                                                    jobId, libraries, classPaths),
                                    libraries,
                                    classPaths,
                                    systemClassLoader,
                                    flinkConfiguration);
                } else {
                    resolvedClassLoader.verifyClassLoader(libraries, classPaths);
                }

                return resolvedClassLoader;
            }
        }

        @GuardedBy("lockObject")
        private URLClassLoader createUserCodeClassLoader(
                JobID jobId,
                Collection<PermanentBlobKey> requiredJarFiles,
                Collection<URL> requiredClasspaths)
                throws IOException {
            try {
                final URL[] libraryURLs =
                        new URL[requiredJarFiles.size() + requiredClasspaths.size()];
                int count = 0;
                // add URLs to locally cached JAR files
                for (PermanentBlobKey key : requiredJarFiles) {
                    libraryURLs[count] = blobService.getFile(jobId, key).toURI().toURL();
                    ++count;
                }

                // add classpaths
                for (URL url : requiredClasspaths) {
                    libraryURLs[count] = url;
                    ++count;
                }

                return classLoaderFactory.createClassLoader(libraryURLs);
            } catch (Exception e) {
                // rethrow or wrap
                ExceptionUtils.tryRethrowIOException(e);
                throw new IOException(
                        "Library cache could not register the user code libraries.", e);
            }
        }

        @GuardedBy("lockObject")
        public int getReferenceCount() {
            return referenceCount;
        }

        @GuardedBy("lockObject")
        private DefaultClassLoaderLease obtainLease() {
            verifyIsNotReleased();
            referenceCount += 1;
            return DefaultClassLoaderLease.create(this);
        }

        private void release() {
            synchronized (lockObject) {
                if (isReleased) {
                    return;
                }

                if (referenceCount > 0) {
                    referenceCount -= 1;
                }

                if (referenceCount == 0) {
                    // Normal job completion path: isShuttingDown=false → execute FS cleanup
                    releaseClassLoader(false);
                    cacheEntries.remove(Tuple2.of(jobId, version));
                }
            }
        }

        @GuardedBy("lockObject")
        private void releaseClassLoader(boolean isShuttingDown) {
            if (resolvedClassLoader != null) {
                resolvedClassLoader.releaseClassLoader(isShuttingDown);
                resolvedClassLoader = null;
            }

            isReleased = true;
        }

        @GuardedBy("lockObject")
        private void verifyIsNotReleased() {
            Preconditions.checkState(
                    !isReleased, "The LibraryCacheEntry has already been released.");
        }
    }

    private static final class DefaultClassLoaderLease
            implements LibraryCacheManager.ClassLoaderLease {

        private final LibraryCacheEntry libraryCacheEntry;

        private boolean isClosed;

        private DefaultClassLoaderLease(LibraryCacheEntry libraryCacheEntry) {
            this.libraryCacheEntry = libraryCacheEntry;
            this.isClosed = false;
        }

        @Override
        public UserCodeClassLoader getOrResolveClassLoader(
                Collection<PermanentBlobKey> requiredJarFiles, Collection<URL> requiredClasspaths)
                throws IOException {
            verifyIsNotClosed();
            return libraryCacheEntry.getOrResolveClassLoader(requiredJarFiles, requiredClasspaths);
        }

        private void verifyIsNotClosed() {
            Preconditions.checkState(!isClosed, "The ClassLoaderHandler has already been closed.");
        }

        @Override
        public void release() {
            if (isClosed) {
                return;
            }

            isClosed = true;

            libraryCacheEntry.release();
        }

        private static DefaultClassLoaderLease create(LibraryCacheEntry libraryCacheEntry) {
            return new DefaultClassLoaderLease(libraryCacheEntry);
        }
    }

    private static final class ResolvedClassLoader implements UserCodeClassLoader {
        private final ClassLoader classLoader;

        /**
         * Set of BLOB keys used for a previous job/task registration.
         *
         * <p>The purpose of this is to make sure, future registrations do not differ in content as
         * this is a contract of the {@link BlobLibraryCacheManager}.
         */
        private final Set<PermanentBlobKey> libraries;

        /**
         * Set of class path URLs used for a previous job/task registration.
         *
         * <p>The purpose of this is to make sure, future registrations do not differ in content as
         * this is a contract of the {@link BlobLibraryCacheManager}.
         */
        private final Set<String> classPaths;

        private final boolean wrapsSystemClassLoader;

        private final Map<String, Runnable> releaseHooks;

        private final Configuration flinkConfiguration;

        private ResolvedClassLoader(
                ClassLoader classLoader,
                Collection<PermanentBlobKey> requiredLibraries,
                Collection<URL> requiredClassPaths,
                boolean wrapsSystemClassLoader,
                Configuration flinkConfiguration) {
            this.classLoader = classLoader;

            // NOTE: do not store the class paths, i.e. URLs, into a set for performance reasons
            //       see http://findbugs.sourceforge.net/bugDescriptions.html#DMI_COLLECTION_OF_URLS
            //       -> alternatively, compare their string representation
            this.classPaths = CollectionUtil.newHashSetWithExpectedSize(requiredClassPaths.size());
            for (URL url : requiredClassPaths) {
                classPaths.add(url.toString());
            }
            this.libraries = new HashSet<>(requiredLibraries);
            this.wrapsSystemClassLoader = wrapsSystemClassLoader;
            this.releaseHooks = new HashMap<>();
            this.flinkConfiguration = flinkConfiguration;
        }

        @Override
        public ClassLoader asClassLoader() {
            return classLoader;
        }

        @Override
        public void registerReleaseHookIfAbsent(String releaseHookName, Runnable releaseHook) {
            releaseHooks.putIfAbsent(releaseHookName, releaseHook);
        }

        private void verifyClassLoader(
                Collection<PermanentBlobKey> requiredLibraries,
                Collection<URL> requiredClassPaths) {
            // Make sure the previous registration referred to the same libraries and class paths.
            // NOTE: the original collections may contain duplicates and may not already be Set
            //       collections with fast checks whether an item is contained in it.

            // lazy construction of a new set for faster comparisons
            if (libraries.size() != requiredLibraries.size()
                    || !new HashSet<>(requiredLibraries).containsAll(libraries)) {

                throw new IllegalStateException(
                        "The library registration references a different set of library BLOBs than"
                                + " previous registrations for this job:\nold:"
                                + libraries
                                + "\nnew:"
                                + requiredLibraries);
            }

            // lazy construction of a new set with String representations of the URLs
            if (classPaths.size() != requiredClassPaths.size()
                    || !requiredClassPaths.stream()
                            .map(URL::toString)
                            .collect(Collectors.toSet())
                            .containsAll(classPaths)) {

                throw new IllegalStateException(
                        "The library registration references a different set of library BLOBs than"
                                + " previous registrations for this job:\nold:"
                                + classPaths
                                + "\nnew:"
                                + requiredClassPaths);
            }
        }

        /**
         * Release the class loader to ensure any file descriptors are closed and the cached
         * libraries are deleted immediately.
         *
         * <p>This method also cleans up Hadoop FileSystem cache based on configured strategy to
         * prevent ClassLoader leak.
         *
         * @param isShuttingDown true if called during TM/JM process shutdown (via onStop →
         *     shutdown()), false if called during normal job completion (via
         *     ClassLoaderLease.release())
         */
        private void releaseClassLoader(boolean isShuttingDown) {
            runReleaseHooks();

            if (!wrapsSystemClassLoader) {
                try {
                    ((Closeable) classLoader).close();
                } catch (IOException e) {
                    LOG.warn(
                            "Failed to release user code class loader for "
                                    + Arrays.toString(libraries.toArray()));
                }
            }
            // clear potential references to user-classes in the singleton cache
            TypeFactory.defaultInstance().clearCache();

            // Clean up Hadoop FileSystem cache to prevent ClassLoader leak
            cleanupHadoopFileSystemCache(isShuttingDown);
        }

        /**
         * Clean up Hadoop FileSystem cache based on configured strategy.
         *
         * <p>If {@code isShuttingDown=true} (called from TM/JM onStop → shutdown()), cleanup is
         * skipped: the process is about to exit and the OS will reclaim all resources.
         *
         * @param isShuttingDown true if TM/JM is shutting down (skip cleanup)
         */
        private void cleanupHadoopFileSystemCache(boolean isShuttingDown) {
            if (isShuttingDown) {
                LOG.info(
                        "TM/JM is shutting down, skip Hadoop FileSystem cleanup for libraries: {}",
                        libraries);
                return;
            }

            if (wrapsSystemClassLoader) {
                LOG.debug(
                        "Hadoop cleanup strategy not applicable for system ClassLoader, skipping it");
                return;
            }

            final HadoopFsCleanupStrategy strategy =
                    flinkConfiguration.get(CoreOptions.HADOOP_FS_CLEANUP_STRATEGY);
            final boolean failOnError =
                    flinkConfiguration.getBoolean(CoreOptions.HADOOP_FS_CLEANUP_FAIL_ON_ERROR);
            final long timeoutMs =
                    flinkConfiguration.getLong(CoreOptions.HADOOP_FS_CLEANUP_TIMEOUT_MS);

            LOG.info(
                    "Hadoop FileSystem cleanup strategy: {} for libraries: {}",
                    strategy,
                    libraries);

            switch (strategy) {
                case CLOSE_ALL:
                    cleanupWithTimeout(
                            () -> cleanupHadoopFileSystemCloseAll(failOnError),
                            timeoutMs,
                            failOnError);
                    break;

                case SELECTIVE:
                    cleanupWithTimeout(
                            () -> cleanupHadoopFileSystemSelective(classLoader, failOnError),
                            timeoutMs,
                            failOnError);
                    break;

                case NONE:
                default:
                    LOG.debug(
                            "FileSystem cleanup strategy is NONE, skipping cleanup for libraries: {}",
                            libraries);
                    break;
            }
        }

        /**
         * Execute a cleanup task with timeout protection.
         *
         * <p>The cleanup task runs in a separate daemon thread. If it exceeds {@code timeoutMs},
         * the task is cancelled and either an exception is thrown (if {@code failOnError=true}) or
         * a warning is logged.
         *
         * <p>Note: {@link InterruptedException} from {@link java.util.concurrent.Future#get(long,
         * TimeUnit)} means the <em>current (calling) thread</em> was interrupted while waiting for
         * the cleanup thread to finish. In this case we cancel the cleanup task, restore the
         * interrupted status and return immediately — regardless of {@code failOnError}, because an
         * interrupt is a thread-level signal that should propagate upward rather than be suppressed
         * by cleanup policy.
         */
        private void cleanupWithTimeout(Runnable cleanupTask, long timeoutMs, boolean failOnError) {
            // A new single-thread executor is created per invocation rather than reusing a shared
            // one. This is intentional: cleanup runs at most once per ResolvedClassLoader lifetime
            // (triggered only on normal job completion, not during TM/JM shutdown), so the
            // per-invocation thread-creation overhead is negligible and keeping a shared executor
            // alive would needlessly hold resources between job completions.
            ExecutorService executor =
                    Executors.newSingleThreadExecutor(
                            r -> {
                                Thread t = new Thread(r, "hadoop-fs-cleanup");
                                t.setDaemon(true);
                                return t;
                            });

            Future<?> future = executor.submit(cleanupTask);
            try {
                future.get(timeoutMs, TimeUnit.MILLISECONDS);
                LOG.debug("Hadoop FileSystem cleanup completed successfully");
            } catch (TimeoutException e) {
                future.cancel(true);
                String msg =
                        String.format(
                                "Hadoop FileSystem cleanup timed out after %d ms for libraries: %s",
                                timeoutMs, libraries);
                LOG.error(msg, e);
                if (failOnError) {
                    throw new FlinkRuntimeException(msg, e);
                }
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                String msg = "Hadoop FileSystem cleanup failed for libraries: " + libraries;
                LOG.error(msg, cause);
                if (failOnError) {
                    if (cause instanceof RuntimeException) {
                        throw (RuntimeException) cause;
                    }
                    throw new FlinkRuntimeException(msg, cause);
                }
            } catch (InterruptedException e) {
                // The calling thread (not the cleanup thread) was interrupted while waiting.
                // Cancel the cleanup task and restore the interrupted flag so callers can react.
                // Do NOT consult failOnError here: an interrupt is a thread-level lifecycle signal
                // and must always be propagated, not suppressed by cleanup policy.
                future.cancel(true);
                Thread.currentThread().interrupt();
                LOG.warn(
                        "Calling thread interrupted while waiting for Hadoop FileSystem cleanup"
                                + " for libraries: {}; cleanup may be incomplete",
                        libraries);
            } finally {
                executor.shutdownNow();
            }
        }

        /**
         * Clean up all Hadoop FileSystem instances by calling {@link FileSystem#closeAll()}.
         *
         * @param failOnError whether to throw exception if cleanup fails
         */
        private void cleanupHadoopFileSystemCloseAll(boolean failOnError) {
            try {
                LOG.info("Calling FileSystem.closeAll() to prevent ClassLoader leak");
                FileSystem.closeAll();
                LOG.info("Successfully closed all Hadoop FileSystem instances");
            } catch (Exception e) {
                String errorMsg =
                        String.format(
                                "Failed to close Hadoop FileSystem instances for libraries: %s",
                                libraries);
                LOG.error(errorMsg, e);

                if (failOnError) {
                    throw new FlinkRuntimeException(errorMsg, e);
                }
            }
        }

        /**
         * Selectively clean up only the Hadoop FileSystem instances whose {@link
         * org.apache.hadoop.conf.Configuration} references the given {@code targetClassLoader} (or
         * any of its ancestors).
         *
         * <p>This method uses reflection to access {@code FileSystem.CACHE} internal map so that
         * only the FileSystem instances belonging to {@code targetClassLoader} are removed, leaving
         * other jobs' FileSystem instances untouched.
         *
         * <p>Reflected {@link Field} objects are resolved locally within this method. They are not
         * cached because:
         *
         * <ul>
         *   <li>This method is called at most once per {@link ResolvedClassLoader} instance (when
         *       the ClassLoader is released).
         *   <li>The {@link ResolvedClassLoader} instance itself is discarded immediately after
         *       release, so there is no repeated-call benefit from caching.
         *   <li>Keeping the fields local makes the scope and lifetime explicit, and avoids
         *       unnecessary reflection work when the strategy is not SELECTIVE.
         * </ul>
         *
         * @param targetClassLoader the ClassLoader being released
         * @param failOnError whether to rethrow exceptions from cleanup
         */
        private void cleanupHadoopFileSystemSelective(
                ClassLoader targetClassLoader, boolean failOnError) {
            try {
                LOG.info(
                        "Performing selective Hadoop FileSystem cleanup for ClassLoader: {}",
                        targetClassLoader);

                // Step 1: obtain FileSystem.CACHE via reflection
                final Field cacheField;
                try {
                    cacheField = FileSystem.class.getDeclaredField("CACHE");
                    cacheField.setAccessible(true);
                } catch (NoSuchFieldException e) {
                    LOG.warn("CACHE field not found in FileSystem class; skip selective cleanup");
                    return;
                }
                Object cache = cacheField.get(null);
                if (cache == null) {
                    LOG.warn("FileSystem.CACHE is null; skip selective cleanup");
                    return;
                }

                // Step 2: obtain Cache.map via reflection
                final Field mapField;
                try {
                    mapField = cache.getClass().getDeclaredField("map");
                    mapField.setAccessible(true);
                } catch (NoSuchFieldException e) {
                    LOG.warn("map field not found in Cache class; skip selective cleanup");
                    return;
                }

                // Step 3: iterate map under Cache's own monitor (mirrors Hadoop's synchronisation)
                List<Object> keysToRemove = new ArrayList<>();
                List<FileSystem> fileSystemsToClose = new ArrayList<>();

                synchronized (cache) {
                    @SuppressWarnings("unchecked")
                    Map<Object, FileSystem> cacheMap =
                            (Map<Object, FileSystem>) mapField.get(cache);
                    if (cacheMap == null) {
                        LOG.warn("Cache.map is null; skip selective cleanup");
                        return;
                    }

                    LOG.debug("Total FileSystem cache entries: {}", cacheMap.size());

                    for (Map.Entry<Object, FileSystem> entry : cacheMap.entrySet()) {
                        FileSystem fs = entry.getValue();
                        if (isAssociatedWithClassLoader(fs, targetClassLoader)) {
                            keysToRemove.add(entry.getKey());
                            fileSystemsToClose.add(fs);
                        }
                    }

                    // Remove matching entries from the live map while still holding the lock
                    for (Object key : keysToRemove) {
                        cacheMap.remove(key);
                    }
                }

                LOG.info(
                        "Removing {} FileSystem entries associated with ClassLoader: {}",
                        fileSystemsToClose.size(),
                        targetClassLoader);

                // Step 4: close collected FileSystem instances outside the cache lock
                closeFileSystemInstances(fileSystemsToClose, failOnError);

                LOG.info(
                        "Selective Hadoop FileSystem cleanup complete for ClassLoader: {}",
                        targetClassLoader);

            } catch (IllegalAccessException e) {
                handleCleanupException(
                        "Cannot access Hadoop FileSystem internal fields", e, failOnError);
            } catch (Exception e) {
                handleCleanupException(
                        "Unexpected error during selective FileSystem cleanup", e, failOnError);
            }
        }

        /**
         * Returns {@code true} if the given {@link FileSystem}'s Hadoop {@link
         * org.apache.hadoop.conf.Configuration} references a ClassLoader that is identical to, or a
         * child of, {@code targetClassLoader}.
         */
        private boolean isAssociatedWithClassLoader(FileSystem fs, ClassLoader targetClassLoader) {
            try {
                org.apache.hadoop.conf.Configuration hadoopConf = fs.getConf();
                if (hadoopConf == null) {
                    return false;
                }
                ClassLoader fsClassLoader = hadoopConf.getClassLoader();
                // Walk up the ClassLoader parent chain
                ClassLoader cl = fsClassLoader;
                while (cl != null) {
                    if (cl == targetClassLoader) {
                        return true;
                    }
                    cl = cl.getParent();
                }
                return false;
            } catch (Exception e) {
                LOG.debug(
                        "Error checking ClassLoader association for FileSystem {}: {}",
                        fs,
                        e.getMessage());
                return false;
            }
        }

        /**
         * Close a list of FileSystem instances, optionally setting {@code isCached=false} first.
         */
        private void closeFileSystemInstances(
                List<FileSystem> fileSystemsToClose, boolean failOnError) {
            for (FileSystem fs : fileSystemsToClose) {
                try {
                    // Clear isCached flag if present (prevents double-close issues in some Hadoop
                    // versions)
                    setIsCachedToFalse(fs);
                    fs.close();
                    LOG.debug("Closed FileSystem: {}", fs.getClass().getName());
                } catch (IOException e) {
                    LOG.warn(
                            "Failed to close FileSystem {} during selective cleanup",
                            fs.getClass().getName(),
                            e);
                    if (failOnError) {
                        throw new FlinkRuntimeException(
                                "Failed to close FileSystem during selective cleanup", e);
                    }
                }
            }
        }

        /**
         * Set the {@code isCached} field of a {@link FileSystem} to {@code false} if the field
         * exists. This avoids Hadoop's internal guard that skips closing an already-cached FS.
         */
        private void setIsCachedToFalse(FileSystem fs) {
            // isCached field does not exist in all Hadoop versions; absence is expected.
            final Field isCachedField;
            try {
                isCachedField = fs.getClass().getDeclaredField("isCached");
                isCachedField.setAccessible(true);
            } catch (NoSuchFieldException e) {
                LOG.debug(
                        "isCached field not found in {}; skip clearing it",
                        fs.getClass().getSimpleName());
                return;
            }
            try {
                isCachedField.setBoolean(fs, false);
            } catch (IllegalAccessException e) {
                LOG.debug("Cannot set isCached=false on FileSystem {}: {}", fs, e.getMessage());
            }
        }

        private void handleCleanupException(String message, Exception e, boolean failOnError) {
            LOG.error(message, e);
            if (failOnError) {
                throw new FlinkRuntimeException(message, e);
            }
        }

        private void runReleaseHooks() {
            Set<Map.Entry<String, Runnable>> hooks = releaseHooks.entrySet();
            if (!hooks.isEmpty()) {
                for (Map.Entry<String, Runnable> hookEntry : hooks) {
                    try {
                        LOG.debug("Running class loader shutdown hook: {}.", hookEntry.getKey());
                        hookEntry.getValue().run();
                    } catch (Throwable t) {
                        LOG.warn(
                                "Failed to run release hook '{}' for user code class loader.",
                                hookEntry.getValue(),
                                t);
                    }
                }

                releaseHooks.clear();
            }
        }
    }
}
