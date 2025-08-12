/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.connectors.kafka.internals;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.SerializableObject;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A synchronization primitive used by the two clusters producer main thread to wait for the records
 * resending.
 */
@Internal
public class ProducerLatch implements Serializable {

    private static final long serialVersionUID = -7672623477068442072L;

    protected static final Logger LOG = LoggerFactory.getLogger(ProducerLatch.class);

    private final SerializableObject lock = new SerializableObject();

    private volatile boolean wakeup;
    private volatile boolean isCheckpoint;
    private volatile Throwable error;

    public ProducerLatch() {
        this.wakeup = false;
        this.isCheckpoint = false;
        this.error = null;
    }

    public void waitUntilWakeup(boolean isCheckpoint) throws Exception {
        synchronized (lock) {
            this.isCheckpoint = isCheckpoint;
            while (!wakeup) {
                lock.wait();
            }

            checkError();
        }
    }

    public void wakeup() {
        synchronized (lock) {
            wakeup = true;
            lock.notifyAll();
        }
    }

    public void block() {
        synchronized (lock) {
            wakeup = false;
            lock.notifyAll();
        }
    }

    public void reportError(Throwable t) {
        checkNotNull(t);

        synchronized (lock) {
            // do not override the initial exception
            if (error == null) {
                error = t;
            }
            lock.notifyAll();
        }
    }

    public void checkError() throws Exception {
        if (error != null) {
            throw new Exception("Failed to send data to Kafka: " + error.getMessage(), error);
        }
    }

    public boolean isCheckpoint() {
        return isCheckpoint;
    }

    public boolean isWakeup() {
        return wakeup;
    }
}
