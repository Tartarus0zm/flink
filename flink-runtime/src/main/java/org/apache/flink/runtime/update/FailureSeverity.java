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

package org.apache.flink.runtime.update;

/** The severity of failure during job update. */
public enum FailureSeverity {

    /** Represent no exception occurred during job update. */
    NONE,

    /**
     * Represent the exception that occurs during job update will not have any impact on the
     * original job.
     */
    LOW,

    /**
     * Represent the exception an exception that occurs during job update will affect the original
     * job, and JM will recover through JM failover.
     */
    CRITICAL
}
