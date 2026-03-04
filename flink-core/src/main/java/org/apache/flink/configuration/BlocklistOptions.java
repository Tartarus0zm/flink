/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.configuration;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.annotation.docs.Documentation;

import java.time.Duration;

import static org.apache.flink.configuration.ConfigOptions.key;

/** Configuration options for the blocklist. */
@PublicEvolving
public class BlocklistOptions {

    /** The timeout duration of resource to remove it from blocklist. */
    @Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
    public static final ConfigOption<Duration> BLOCKLIST_RESOURCE_TIMEOUT_DURATION =
            key("blocklist.resource.timeout-duration")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(5))
                    .withDescription(
                            "The timeout duration of resource to remove it from blocklist");

    @Documentation.Section({Documentation.Sections.EXPERT_SCHEDULING})
    public static final ConfigOption<Boolean> BLOCKLIST_ENABLED =
            key("blocklist.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "If true, Flink will automatically detect the blocked task managers or nodes.");

    /** The interval to check blocked resource whether timeout. */
    @Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
    public static final ConfigOption<Duration> RESOURCE_TIMEOUT_CHECK_INTERVAL =
            key("blocklist.resource.timeout-check-interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(1))
                    .withDescription("The interval to check blocked resource whether timeout.");

    /** The min interval to skip merge blocked resource. */
    @Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
    public static final ConfigOption<Duration> RESOURCE_MIN_MERGE_INTERVAL =
            key("blocklist.resource.min-merge-interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(3))
                    .withDescription("The min interval to skip merge blocked resource.");

    /** The timeout to remove node from blocklist. */
    @Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
    public static final ConfigOption<Duration> NODE_EVICT_TIMEOUT =
            key("blocklist.node.evict.additional-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(15))
                    .withDescription("The timeout to remove node from blocklist.");

    /** The additional timeout for evicted task manager to extend its timeout duration. */
    @Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
    public static final ConfigOption<Duration> TASKMANAGER_EVICT_ADDITIONAL_TIMEOUT =
            key("blocklist.taskmanager.evict.additional-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(10))
                    .withDescription(
                            "The additional timeout for evicted task manager to extend its timeout duration.");

    /** The threshold of forbid request new resource on blocked node. */
    @Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
    public static final ConfigOption<Integer> NODE_FORBID_REQUEST_THRESHOLD =
            key("blocklist.node.forbid-request.threshold")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "The threshold of forbid request new resource on blocked node.");

    /** The threshold of evict all resource on blocked node. */
    @Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
    public static final ConfigOption<Integer> NODE_EVICT_THRESHOLD =
            key("blocklist.node.evict.threshold")
                    .intType()
                    .defaultValue(3)
                    .withDescription("The threshold of evict all resource on blocked node.");

    /** The max number of forbid request node in blocklist. */
    @Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
    public static final ConfigOption<Integer> NODE_FORBID_REQUEST_MAX_NUMBER =
            key("blocklist.node.forbid-request.max-number")
                    .intType()
                    .defaultValue(5)
                    .withDescription("The max number of forbid request node in blocklist.");

    /** The threshold of evict task on taskmanager. */
    @Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
    public static final ConfigOption<Integer> TASKMANAGER_EVICT_THRESHOLD =
            key("blocklist.taskmanager.evict.threshold")
                    .intType()
                    .defaultValue(2)
                    .withDescription("The threshold of evict task on taskmanager.");

    /** The max number of evict taskmanager in blocklist. */
    @Documentation.Section(Documentation.Sections.EXPERT_SCHEDULING)
    public static final ConfigOption<Integer> TASKMANAGER_EVICT_MAX_NUMBER =
            key("blocklist.taskmanager.evict.max-number")
                    .intType()
                    .defaultValue(5)
                    .withDescription("The max number of evict taskmanager in blocklist.");
}
