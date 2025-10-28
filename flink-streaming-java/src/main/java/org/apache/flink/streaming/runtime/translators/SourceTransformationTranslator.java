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

package org.apache.flink.streaming.runtime.translators;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.configuration.KwaiOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.graph.SimpleTransformationTranslator;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.TransformationTranslator;
import org.apache.flink.streaming.api.operators.SourceOperatorFactory;
import org.apache.flink.streaming.api.transformations.SourceTransformation;
import org.apache.flink.util.HttpUtils;
import org.apache.flink.util.KwaiConstants;
import org.apache.flink.util.KwaiJsonUtils;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Collections;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A {@link TransformationTranslator} for the {@link SourceTransformation}.
 *
 * @param <OUT> The type of the elements that this source produces.
 */
@Internal
public class SourceTransformationTranslator<OUT, SplitT extends SourceSplit, EnumChkT>
        extends SimpleTransformationTranslator<OUT, SourceTransformation<OUT, SplitT, EnumChkT>> {

    private static final Logger LOG = LoggerFactory.getLogger(SourceTransformationTranslator.class);

    @Override
    protected Collection<Integer> translateForBatchInternal(
            final SourceTransformation<OUT, SplitT, EnumChkT> transformation,
            final Context context) {

        return translateInternal(
                transformation, context, false /* don't emit progressive watermarks */);
    }

    @Override
    protected Collection<Integer> translateForStreamingInternal(
            final SourceTransformation<OUT, SplitT, EnumChkT> transformation,
            final Context context) {

        return translateInternal(transformation, context, true /* emit progressive watermarks */);
    }

    private Collection<Integer> translateInternal(
            final SourceTransformation<OUT, SplitT, EnumChkT> transformation,
            final Context context,
            boolean emitProgressiveWatermarks) {
        checkNotNull(transformation);
        checkNotNull(context);

        final StreamGraph streamGraph = context.getStreamGraph();
        final String slotSharingGroup = context.getSlotSharingGroup();
        final int transformationId = transformation.getId();
        final ExecutionConfig executionConfig = streamGraph.getExecutionConfig();

        SourceOperatorFactory<OUT> operatorFactory =
                new SourceOperatorFactory<>(
                        transformation.getSource(),
                        transformation.getWatermarkStrategy(),
                        emitProgressiveWatermarks);

        operatorFactory.setChainingStrategy(transformation.getChainingStrategy());
        operatorFactory.setCoordinatorListeningID(transformation.getCoordinatorListeningID());

        streamGraph.addSource(
                transformationId,
                slotSharingGroup,
                transformation.getCoLocationGroupKey(),
                operatorFactory,
                null,
                transformation.getOutputType(),
                "Source: " + transformation.getName());

        int parallelism =
                transformation.getParallelism() != ExecutionConfig.PARALLELISM_DEFAULT
                        ? transformation.getParallelism()
                        : executionConfig.getParallelism();
        if (emitProgressiveWatermarks) {
            // Optimizing parallelism for kafka source
            int newParallelism =
                    computeSourceParallelismAccordingToKafkaTopicPartitions(
                            transformation.getSource(), parallelism, context);
            if (newParallelism > 0) {
                streamGraph.setParallelism(transformationId, newParallelism, true);
            } else {
                streamGraph.setParallelism(
                        transformationId, parallelism, transformation.isParallelismConfigured());
            }
        } else {
            streamGraph.setParallelism(
                    transformationId, parallelism, transformation.isParallelismConfigured());
        }

        streamGraph.setMaxParallelism(transformationId, transformation.getMaxParallelism());

        streamGraph.setSupportsConcurrentExecutionAttempts(
                transformationId, transformation.isSupportsConcurrentExecutionAttempts());

        return Collections.singleton(transformationId);
    }

    private int computeSourceParallelismAccordingToKafkaTopicPartitions(
            Source<OUT, SplitT, EnumChkT> source, int parallelism, final Context context) {
        String sourceClassName = source.getClass().getCanonicalName();
        String sourceName = source.getName();
        if (needSourceParallelismNormalization(sourceClassName, context)) {
            int kafkaTopicPartitions =
                    getKafkaTopicPartitions(sourceName, context.getGraphGeneratorConfig());
            if (kafkaTopicPartitions > 0) {
                if (parallelism > kafkaTopicPartitions) {
                    LOG.info(
                            "Optimize source parallelism from {} to {} because "
                                    + "current source parallelism > topic partitions",
                            parallelism,
                            kafkaTopicPartitions);
                    parallelism = kafkaTopicPartitions;
                } else {
                    LOG.info(
                            "Don't need to optimize source parallelism because "
                                    + "current source parallelism: {} <= topic partitions: {}",
                            parallelism,
                            kafkaTopicPartitions);
                }
            } else {
                LOG.warn(
                        "Could not get the topic's partitions, so keep the original source parallelism.");
            }
        }
        return -1;
    }

    private boolean needSourceParallelismNormalization(
            String sourceClassName, final Context context) {
        return (KwaiConstants.FLINK_KAFKA_SOURCE_FULL_NAME.equals(sourceClassName))
                && context.getGraphGeneratorConfig()
                        .get(KwaiOptions.KWAI_KAFKA_SOURCE_PARALLELISM_NORMALIZATION_ENABLED);
    }

    private int getKafkaTopicPartitions(String sourceName, ReadableConfig flinkConfig) {
        int finalPartitions = -1;
        String jobDomain = flinkConfig.get(KwaiOptions.JOB_RUNNTIME_DOMAIN);
        if (StringUtils.isEmpty(jobDomain)) {
            LOG.warn("Kafka Source getKafkaTopicPartitions got illegal domain:{}", jobDomain);
            return finalPartitions;
        }

        if (StringUtils.isEmpty(sourceName)
                || !sourceName.matches(KwaiConstants.SOURCE_NAME_REGEX)) {
            return finalPartitions;
        }

        String[] sourceNameRaw = sourceName.split(KwaiConstants.SEMICOLON);
        if (sourceNameRaw.length < 3) {
            return finalPartitions;
        }

        String cluster = sourceNameRaw[0].replaceAll(KwaiConstants.TOPIC_NAME_REPLACE_REGEX, "");
        String[] topics = sourceNameRaw[1].split(KwaiConstants.COMMA);

        if ("null".equals(cluster) || KwaiConstants.UNKNOWN.equals(cluster)) {
            return finalPartitions;
        }

        for (String topic : topics) {
            try {
                String payload = "cluster=" + cluster.trim() + "&topic=" + topic.trim();
                String response =
                        HttpUtils.sendQingtengHttpGet(
                                jobDomain,
                                flinkConfig,
                                KwaiConstants.CHECK_KAFKA_TOPIC_PARTITIONS_API + payload);
                String responsePartitions =
                        KwaiJsonUtils.getValueByKeyFromDataParam(response, "kpartition");
                if (StringUtils.isNotEmpty(responsePartitions)) {
                    finalPartitions =
                            Math.max(finalPartitions, Integer.parseInt(responsePartitions));
                }
            } catch (Throwable t) {
                LOG.warn("Get kafka cluster: {} topic: {} partitions failed.", cluster, topic, t);
            }
        }

        return finalPartitions;
    }
}
