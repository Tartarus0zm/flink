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

package org.apache.flink.runtime.executionmanager;

import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;

import java.io.Serializable;

/** Reported by kafka status. */
public class SourceStatus implements Serializable {
    private final long generateTime;
    private final ExecutionAttemptID executionAttemptID;

    // progress can be kafka timestamp or watermark.
    private final long progress;
    private final long speedSec;

    private final boolean limited;

    public SourceStatus(
            long generateTime,
            ExecutionAttemptID executionAttemptID,
            long progress,
            long speedSec,
            boolean limited) {
        this.generateTime = generateTime;
        this.executionAttemptID = executionAttemptID;
        this.progress = progress;
        this.speedSec = speedSec;
        this.limited = limited;
    }

    public long predictProgress(long targetTime) {
        return progress + speedSec * (targetTime - generateTime) / 1000;
    }

    public long getGenerateTime() {
        return generateTime;
    }

    public ExecutionAttemptID getExecutionAttemptID() {
        return executionAttemptID;
    }

    public long getProgress() {
        return progress;
    }

    public long getSpeedSec() {
        return speedSec;
    }

    public boolean isLimited() {
        return limited;
    }

    @Override
    public String toString() {
        return "SourceStatus{"
                + "generateTime="
                + generateTime
                + ", executionAttemptID="
                + executionAttemptID
                + ", progress="
                + progress
                + ", speedSec="
                + speedSec
                + ", limited="
                + limited
                + '}';
    }
}
