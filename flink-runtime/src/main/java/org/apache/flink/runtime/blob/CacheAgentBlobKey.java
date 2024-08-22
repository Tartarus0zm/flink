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

package org.apache.flink.runtime.blob;

import org.apache.flink.util.AbstractID;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;

/** BLOB key referencing permanent BLOB files download by cache-agent on k8s. */
public class CacheAgentBlobKey extends PermanentBlobKey {
    private final String remoteFilePath;
    private final String checksum;

    private static final byte[] CONST_KEY = new byte[SIZE];
    private static final byte[] CONST_RANDOM = new byte[AbstractID.SIZE];

    public CacheAgentBlobKey(String checksum, String remoteFilePath) {
        super(BlobType.CACHE_AGENT_BLOB, CONST_KEY, CONST_RANDOM);
        this.remoteFilePath = remoteFilePath;
        this.checksum = checksum;
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof CacheAgentBlobKey)) {
            return false;
        }
        final CacheAgentBlobKey bk = (CacheAgentBlobKey) obj;
        return super.equals(obj)
                && Objects.equals(this.remoteFilePath, bk.remoteFilePath)
                && Objects.equals(this.checksum, bk.checksum);
    }

    @Override
    public int hashCode() {
        int result = super.hashCode();
        result = result * 37 + this.remoteFilePath.hashCode();
        result = result * 37 + this.checksum.hashCode();
        return result;
    }

    @Override
    public int compareTo(BlobKey o) {
        CacheAgentBlobKey bk = (CacheAgentBlobKey) o;
        int result = super.compareTo(o);
        if (result == 0) {
            int checksumCompare = this.checksum.compareTo(bk.checksum);
            return checksumCompare != 0
                    ? checksumCompare
                    : this.remoteFilePath.compareTo(bk.remoteFilePath);
        }
        return result;
    }

    @Override
    void writeToOutputStream(OutputStream outputStream) throws IOException {
        super.writeToOutputStream(outputStream);
        BlobUtils.writeString(outputStream, this.checksum);
        BlobUtils.writeString(outputStream, this.remoteFilePath);
    }

    @Override
    public byte[] getHash() {
        throw new UnsupportedOperationException("CacheAgentBlobKey not support get hash");
    }

    @Override
    public String getHashString() {
        return checksum;
    }

    public String getRemoteFilePath() {
        return remoteFilePath;
    }

    @Override
    public String getFileName() {
        return new File(remoteFilePath).getName();
    }
}
