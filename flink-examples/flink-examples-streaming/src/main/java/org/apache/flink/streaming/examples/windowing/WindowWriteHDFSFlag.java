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

package org.apache.flink.streaming.examples.windowing;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.formats.compress.CompressWriterFactory;
import org.apache.flink.formats.compress.extractor.DefaultExtractor;
import org.apache.flink.formats.json.JsonNodeDeserializationSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.TimeCharacteristic;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.AssignerWithPunctuatedWatermarks;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileProcessFunction;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer010;
import org.apache.flink.streaming.examples.windowing.operator.HDFSFlagCommitterOperator;
import org.apache.flink.util.Collector;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.kafka.clients.consumer.ConsumerConfig;

import javax.annotation.Nullable;

import java.util.Iterator;
import java.util.Properties;

/**
 * use flink streaming mode write file to hdfs.
 * when checkpoint is success and current watermark greater than window max time,
 * then we will create success file on hdfs.
 */
public class WindowWriteHDFSFlag {

	private static final String HDFS_PARENT_PATH = "hdfs.parent.path";
	private static final String KAFKA_SOURCE_TOPIC = "kafka.source.topic";
	private static final String KAFKA_GROUP_ID = "kafka.group.id";
	private static final String KAFKA_BROKER_LIST = "kafka.broker.list";
	private static final String FLINK_WINDOW_SIZE_MINUTE = "flink.window.size.minute";

	/**
	 * input topic json demo.
	 * {"name":"flink3","age":3,"alive":false,"eventTime":1609844219049,"extra":{"phone":3,"email":"3@kuaishou.com"}}
	 */
	public static void main(String[] args) throws Exception {
		StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
		env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime);
		env.enableCheckpointing(180000, CheckpointingMode.EXACTLY_ONCE);

		ParameterTool tool = ParameterTool.fromArgs(args);

		String path = tool.get(HDFS_PARENT_PATH);

		StreamingFileProcessFunction<ObjectNode> streamingFileSink = StreamingFileProcessFunction
			.forBulkFormat(new Path(path), new CompressWriterFactory(new DefaultExtractor()))
			.withBucketAssigner(new KeyBucketAssigner())
			.withRollingPolicy(OnCheckpointRollingPolicy.build())
			.build();

		Properties properties = getConsumerCommonProperties(tool.get(KAFKA_GROUP_ID));
		properties.put("bootstrap.servers", tool.get(KAFKA_BROKER_LIST));

		FlinkKafkaConsumer010<ObjectNode> consumer010 =
			new FlinkKafkaConsumer010(tool.get(KAFKA_SOURCE_TOPIC), new JsonNodeDeserializationSchema(), properties);

		DataStream dataStream =
			env.addSource(consumer010.assignTimestampsAndWatermarks(new AssignerWithPunctuatedWatermarks<ObjectNode>() {
				@Override
				public long extractTimestamp(ObjectNode o, long l) {
					return o.get("eventTime").asLong();
				}

				@Nullable
				@Override
				public Watermark checkAndGetNextWatermark(ObjectNode o, long l) {
					return new Watermark(l - 30000L);
				}
			})).keyBy(new KeySelector<ObjectNode, Integer>() {
				@Override
				public Integer getKey(ObjectNode jsonNodes) throws Exception {
					return jsonNodes.get("age").asInt(0) % 10;
				}
			}).timeWindow(Time.minutes(tool.getLong(FLINK_WINDOW_SIZE_MINUTE, 2L))).process(new ProcessWindowFunction<ObjectNode, ObjectNode, Integer, TimeWindow>() {

				private ObjectMapper mapper;
				@Override
				public void open(Configuration parameters) throws Exception {
					super.open(parameters);
					mapper = new ObjectMapper();
				}

				@Override
				public void process(Integer integer, Context context, Iterable<ObjectNode> iterable, Collector<ObjectNode> collector) throws Exception {
					Iterator windowData = iterable.iterator();
					ObjectNode objectNode = mapper.createObjectNode();
					objectNode.put("key_by_num", integer);
					long count = 0L;
					while (windowData.hasNext()) {
						windowData.next();
						count++;
					}
					objectNode.put("count_num", count);
					objectNode.put("window_start", context.window().getStart());
					objectNode.put("window_end", context.window().getEnd());
					objectNode.put("timestamp", System.currentTimeMillis());
					collector.collect(objectNode);
				}
			}).process(streamingFileSink);

		String operatorName = "write hdfs flag";
		TypeInformation<HDFSFlagCommitterOperator> outTypeInfo = TypeInformation.of(HDFSFlagCommitterOperator.class);
		StreamOperatorFactory<Object> operatorFactory = SimpleOperatorFactory.of(new HDFSFlagCommitterOperator(path, env.getConfiguration(),
			tool.getLong(FLINK_WINDOW_SIZE_MINUTE, 2L) * 60 * 1000L, 0L));
		dataStream.getTransformation().getOutputType();
		OneInputTransformation resultTransform = new OneInputTransformation(
			dataStream.getTransformation(),
			operatorName,
			operatorFactory,
			TypeInformation.of(Void.class),
			1);

		env.addOperator(resultTransform);
		env.execute("test-hdfs-flag-sink");
	}

	public static Properties getConsumerCommonProperties(String groupId) {
		Properties properties = new Properties();
		properties.setProperty("client.id", String.format("consumer-%s-%d", groupId, System.currentTimeMillis()));
		properties.setProperty("group.id", groupId);
		properties.setProperty("max.partition.fetch.bytes", "3145728");
		properties.setProperty("auto.offset.reset", "latest");
		properties.setProperty("heartbeat.interval.ms", "10000");
		properties.setProperty("flink.partition-discovery.interval-millis", "60000");
		properties.setProperty("session.timeout.ms", "60000");
		properties.setProperty("request.timeout.ms", "65000");
		properties.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
		properties.setProperty(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "30000");
		return properties;
	}

	/**
	 * Use first field for buckets.
	 */
	public static final class KeyBucketAssigner implements BucketAssigner<ObjectNode, String> {

		private static final long serialVersionUID = 987325769970523326L;

		@Override
		public String getBucketId(final ObjectNode element, final Context context) {
			return element.get("window_start").asText() + "/" + element.get("key_by_num").asText();
		}

		@Override
		public SimpleVersionedSerializer<String> getSerializer() {
			return SimpleVersionedStringSerializer.INSTANCE;
		}
	}

}
