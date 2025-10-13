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

/** The type of job update. */
public enum JobUpdateRequestType {
    /** Represent a job rescale request. */
    RESCALE_JOB,

    /** Represent a job configuration update request. */
    UPDATE_CONFIG,

    /** Represent a job replacement request. */
    REPLACE_JOB,

    /** Represent an unknown update request. */
    UNKNOWN
}
