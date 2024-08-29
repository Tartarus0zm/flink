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

import org.apache.flink.util.Preconditions;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.function.Supplier;

/** Testing {@link TaskExecutorBlobService}. */
public class TestingTaskExecutorBlobService implements TaskExecutorBlobService {
    private final Supplier<TransientBlobService> transientBlobServiceSupplier;
    private final Supplier<JobPermanentBlobService> jobPermanentBlobServiceSupplier;

    private TestingTaskExecutorBlobService(
            Supplier<TransientBlobService> transientBlobServiceSupplier,
            Supplier<JobPermanentBlobService> jobPermanentBlobServiceSupplier) {
        this.transientBlobServiceSupplier =
                Preconditions.checkNotNull(transientBlobServiceSupplier);
        this.jobPermanentBlobServiceSupplier =
                Preconditions.checkNotNull(jobPermanentBlobServiceSupplier);
    }

    @Override
    public TransientBlobService getTransientBlobService() {
        return transientBlobServiceSupplier.get();
    }

    @Override
    public int getPort() {
        return 0;
    }

    @Override
    public JobPermanentBlobService getPermanentBlobService() {
        return jobPermanentBlobServiceSupplier.get();
    }

    @Override
    public void setBlobServerAddress(InetSocketAddress blobServerAddress) {
        // noop
    }

    @Override
    public void close() throws IOException {
        // noop
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    /** Builder for {@link TestingTaskExecutorBlobService}. */
    public static class Builder {
        private Supplier<TransientBlobService> transientBlobServiceSupplier =
                () -> NoOpTransientBlobService.INSTANCE;
        private Supplier<JobPermanentBlobService> jobPermanentBlobServiceSupplier =
                () -> NoOpJobPermanentBlobService.INSTANCE;

        public Builder setJobPermanentBlobServiceSupplier(
                Supplier<JobPermanentBlobService> jobPermanentBlobServiceSupplier) {
            this.jobPermanentBlobServiceSupplier = jobPermanentBlobServiceSupplier;
            return this;
        }

        public Builder setTransientBlobServiceSupplier(
                Supplier<TransientBlobService> transientBlobServiceSupplier) {
            this.transientBlobServiceSupplier = transientBlobServiceSupplier;
            return this;
        }

        public TestingTaskExecutorBlobService build() {
            return new TestingTaskExecutorBlobService(
                    transientBlobServiceSupplier, jobPermanentBlobServiceSupplier);
        }
    }
}
