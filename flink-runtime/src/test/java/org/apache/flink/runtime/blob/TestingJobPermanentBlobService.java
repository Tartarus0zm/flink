/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.blob;

import org.apache.flink.api.common.JobID;
import org.apache.flink.util.Preconditions;

import java.io.File;
import java.io.IOException;
import java.util.function.BiFunction;
import java.util.function.Consumer;

/** Testing {@link JobPermanentBlobService}. */
public class TestingJobPermanentBlobService implements JobPermanentBlobService {
    private final Consumer<JobID> registerJobConsumer;
    private final Consumer<JobID> releaseJobConsumer;
    private final BiFunction<JobID, PermanentBlobKey, File> getFileFunction;

    private TestingJobPermanentBlobService(
            Consumer<JobID> registerJobConsumer,
            Consumer<JobID> releaseJobConsumer,
            BiFunction<JobID, PermanentBlobKey, File> getFileFunction) {
        this.registerJobConsumer = Preconditions.checkNotNull(registerJobConsumer);
        this.releaseJobConsumer = Preconditions.checkNotNull(releaseJobConsumer);
        this.getFileFunction = Preconditions.checkNotNull(getFileFunction);
    }

    @Override
    public void registerJob(JobID jobId) {
        registerJobConsumer.accept(jobId);
    }

    @Override
    public void releaseJob(JobID jobId) {
        releaseJobConsumer.accept(jobId);
    }

    @Override
    public File getFile(JobID jobId, PermanentBlobKey key) throws IOException {
        return getFileFunction.apply(jobId, key);
    }

    @Override
    public void close() throws IOException {
        // no op
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    /** Builder for {@link TestingJobPermanentBlobService}. */
    public static class Builder {
        private Consumer<JobID> registerJobConsumer = ignore -> {};
        private Consumer<JobID> releaseJobConsumer = ignore -> {};
        private BiFunction<JobID, PermanentBlobKey, File> getFileFunction =
                (jobId, key) -> {
                    throw new UnsupportedOperationException(
                            String.format(
                                    "Could not find file for job id %s and key %s.", jobId, key));
                };

        public Builder setGetFileFunction(
                BiFunction<JobID, PermanentBlobKey, File> getFileFunction) {
            this.getFileFunction = getFileFunction;
            return this;
        }

        public Builder setRegisterJobConsumer(Consumer<JobID> registerJobConsumer) {
            this.registerJobConsumer = registerJobConsumer;
            return this;
        }

        public Builder setReleaseJobConsumer(Consumer<JobID> releaseJobConsumer) {
            this.releaseJobConsumer = releaseJobConsumer;
            return this;
        }

        public TestingJobPermanentBlobService build() {
            return new TestingJobPermanentBlobService(
                    registerJobConsumer, releaseJobConsumer, getFileFunction);
        }
    }
}
