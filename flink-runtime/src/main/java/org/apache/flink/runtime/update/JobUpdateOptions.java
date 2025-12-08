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

import org.apache.flink.annotation.docs.Documentation;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.description.Description;
import org.apache.flink.configuration.description.TextElement;

import java.time.Duration;
import java.util.Map;

import static org.apache.flink.configuration.ConfigOptions.key;

/** Configuration that captures hot-update settings. */
public class JobUpdateOptions {

    public static final String FIELD_NAME_TRIGGER_CHECKPOINT = "trigger-checkpoint";

    public static final String FIELD_NAME_LAZY_RESTORE_STATE_ENABLED = "lazy-restore-state";

    public static final String FIELD_NAME_PRE_ALLOCATE_RESOURCES_ENABLED = "pre-allocate-resources";

    public static final String FIELD_NAME_PRE_ALLOCATE_RESOURCES_TIMEOUT =
            "pre-allocate-resources-timeout";

    /**
     * Config parameter controlling whether hot-update should lazy restore task state when new job
     * starting.
     */
    @Documentation.ExcludeFromDocumentation("Internal config options for job rescale hot-update.")
    public static final ConfigOption<Boolean> HOT_UPDATE_LAZY_RESTORE_STATE_ENABLED =
            key("hot-update.lazy-restore-state.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Controls whether hot-update should lazy restore task state when new job starting.");

    @Documentation.ExcludeFromDocumentation("Internal config options for job rescale hot-update.")
    public static final ConfigOption<Boolean> HOT_UPDATE_RESCALABLE_TASK_LOCAL_STATE_STORE_ENABLED =
            key("hot-update.rescalable-task-local-state-store.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Controls whether hot-update should use rescalable task local state store when new job starting.");

    /** Config parameter controlling which checkpoint type will trigger during hot-update. */
    @Documentation.ExcludeFromDocumentation("Internal config options for job rescale hot-update.")
    public static final ConfigOption<CheckpointTriggerType> HOT_UPDATE_TRIGGER_CHECKPOINT =
            key("hot-update.trigger-checkpoint.type")
                    .enumType(CheckpointTriggerType.class)
                    .defaultValue(CheckpointTriggerType.BEST_EFFORT)
                    .withDescription("Controls how to trigger checkpoint during hot-update.");

    /** Config parameter controlling whether hot-update should pre-allocate resources. */
    @Documentation.ExcludeFromDocumentation("Internal config options for job rescale hot-update.")
    public static final ConfigOption<Boolean> HOT_UPDATE_PRE_ALLOCATE_RESOURCES_ENABLED =
            key("hot-update.pre-allocate-resources.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Controls whether hot-update should pre-allocate resources.");

    /** The timeout in milliseconds for hot-update pre-allocate resources. */
    @Documentation.ExcludeFromDocumentation("Internal config options for job rescale hot-update.")
    public static final ConfigOption<Long> HOT_UPDATE_PRE_ALLOCATE_RESOURCES_TIMEOUT =
            key("hot-update.pre-allocate-resources-timeout")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "The timeout in milliseconds for for hot-update pre-allocate resources.");

    /**
     * The configuration is a clone of ExecutionCheckpointingOptions.CHECKPOINTING_TIMEOUT, because
     * the current ExecutionCheckpointingOptions is under the flink-streaming-java module, it cannot
     * be obtained at the runtime module.
     */
    @Documentation.ExcludeFromDocumentation(
            "Internal config options for job configuration hot-update.")
    public static final ConfigOption<Duration> CHECKPOINTING_TIMEOUT =
            ConfigOptions.key("execution.checkpointing.timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum time that a checkpoint may take before being discarded.");

    /**
     * The configuration is a clone of ExecutionCheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS,
     * because the current ExecutionCheckpointingOptions is under the flink-streaming-java module,
     * it cannot be obtained at the runtime module.
     */
    @Documentation.ExcludeFromDocumentation(
            "Internal config options for job configuration hot-update.")
    public static final ConfigOption<Duration> MIN_PAUSE_BETWEEN_CHECKPOINTS =
            ConfigOptions.key("execution.checkpointing.min-pause")
                    .durationType()
                    .defaultValue(Duration.ZERO)
                    .withDescription(
                            Description.builder()
                                    .text(
                                            "The minimal pause between checkpointing attempts. This setting defines how soon the"
                                                    + "checkpoint coordinator may trigger another checkpoint after it becomes possible to trigger"
                                                    + "another checkpoint with respect to the maximum number of concurrent checkpoints"
                                                    + "(see %s).",
                                            TextElement.code(
                                                    "execution.checkpointing.max-concurrent-checkpoints"))
                                    .linebreak()
                                    .linebreak()
                                    .text(
                                            "If the maximum number of concurrent checkpoints is set to one, this setting makes effectively "
                                                    + "sure that a minimum amount of time passes where no checkpoint is in progress at all.")
                                    .build());

    /**
     * The configuration is a clone of ExecutionCheckpointingOptions.CHECKPOINTING_TIMEOUT, because
     * the current ExecutionCheckpointingOptions is under the flink-streaming-java module, it cannot
     * be obtained at the runtime module.
     */
    @Documentation.ExcludeFromDocumentation(
            "Internal config options for job configuration hot-update.")
    public static final ConfigOption<Duration> CHECKPOINTING_INTERVAL =
            ConfigOptions.key("execution.checkpointing.interval")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "Gets the interval in which checkpoints are periodically scheduled.");

    @Documentation.ExcludeFromDocumentation("Internal config options for job rescale hot-update.")
    public static final ConfigOption<Integer>
            HOT_UPDATE_BEST_EFFORT_CHECKPOINT_LATEST_CONSECUTIVE_SUCCESSFUL_NUMBER =
                    key("hot-update.best-effort-checkpoint.latest-consecutive-successful-number")
                            .intType()
                            .defaultValue(3)
                            .withDescription(
                                    "The required minimum number of the latest consecutive successful checkpoints "
                                            + "to calculate the best-effort checkpoint timeout. "
                                            + "If the number of the latest consecutive successful checkpoints "
                                            + "is less than this option, the best-effort checkpoint cannot be triggered");

    @Documentation.ExcludeFromDocumentation("Internal config options for job rescale hot-update.")
    public static final ConfigOption<Boolean> HOT_UPDATE_FORCE_OVERRIDE_PARALLELISM =
            key("hot-update.force-override-parallelism")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to force override the parallelism of the rescaled operators. "
                                    + "If true, it will override the parallelism even if the parallelism is explicitly configured except source.");

    public static final ConfigOption<Boolean> HOT_UPDATE_FORCE_OVERRIDE_SOURCE_PARALLELISM =
            key("hot-update.force-override-source-parallelism")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to force override the parallelism of the rescaled source operators. "
                                    + "If true, it will override the parallelism even if the parallelism is explicitly configured.");

    @Documentation.ExcludeFromDocumentation("Internal config options for job rescale hot-update.")
    public static final ConfigOption<Duration> HOT_UPDATE_BEST_EFFORT_CHECKPOINT_TIMEOUT =
            key("hot-update.best-effort-checkpoint.timeout")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(10))
                    .withDescription(
                            "The timeout  of best-effort checkpoint. "
                                    + "If any of e2e completed duration of the statistics "
                                    + "checkpoint is more than this option, the best-effort "
                                    + "checkpoint cannot be triggered");

    @Documentation.ExcludeFromDocumentation("Internal config options for job rescale hot-update.")
    public static final ConfigOption<Duration> HOT_UPDATE_BEST_EFFORT_CHECKPOINT_MIN_INTERVAL =
            key("hot-update.best-effort-checkpoint.min-interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(1))
                    .withDescription(
                            "The minimal interval between best-effort checkpoint and last checkpoint triggering timestamp.");

    public static Configuration createRequestConfiguration(Map<String, String> configuration) {
        Configuration requestConfig = new Configuration();
        if (configuration.containsKey(FIELD_NAME_LAZY_RESTORE_STATE_ENABLED)) {
            requestConfig.set(
                    JobUpdateOptions.HOT_UPDATE_LAZY_RESTORE_STATE_ENABLED,
                    Boolean.valueOf(configuration.get(FIELD_NAME_LAZY_RESTORE_STATE_ENABLED)));
        }

        if (configuration.containsKey(FIELD_NAME_PRE_ALLOCATE_RESOURCES_ENABLED)) {
            requestConfig.set(
                    JobUpdateOptions.HOT_UPDATE_PRE_ALLOCATE_RESOURCES_ENABLED,
                    Boolean.valueOf(configuration.get(FIELD_NAME_PRE_ALLOCATE_RESOURCES_ENABLED)));
        }

        if (configuration.containsKey(FIELD_NAME_PRE_ALLOCATE_RESOURCES_TIMEOUT)) {
            requestConfig.set(
                    JobUpdateOptions.HOT_UPDATE_PRE_ALLOCATE_RESOURCES_TIMEOUT,
                    Long.valueOf(configuration.get(FIELD_NAME_PRE_ALLOCATE_RESOURCES_TIMEOUT)));
        }

        if (configuration.containsKey(FIELD_NAME_TRIGGER_CHECKPOINT)) {
            requestConfig.set(
                    JobUpdateOptions.HOT_UPDATE_TRIGGER_CHECKPOINT,
                    Enum.valueOf(
                            CheckpointTriggerType.class,
                            configuration.get(FIELD_NAME_TRIGGER_CHECKPOINT)));
        }

        return requestConfig;
    }

    /** The type represents how to trigger checkpoint and fault tolerance during job hot update. */
    public enum CheckpointTriggerType {
        NONE,

        BEST_EFFORT,

        FORCED
    }
}
