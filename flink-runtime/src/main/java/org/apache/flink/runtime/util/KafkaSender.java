package org.apache.flink.runtime.util;

import org.apache.shaded.kafka.clients.producer.KafkaProducer;
import org.apache.shaded.kafka.clients.producer.ProducerRecord;
import org.apache.shaded.kafka.common.serialization.ByteArraySerializer;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Properties;

/**
 * Send flink info to kafka for future analysis. It is a common kafka sender.
 */
public abstract class KafkaSender<T> implements Serializable {
	private final String topic;
	private final KafkaProducer<byte[], byte[]> producer;

	public KafkaSender(String bootstrapServers, String topic) {
		this.topic = topic;
		this.producer = generateProducer(bootstrapServers);
	}

	private KafkaProducer<byte[], byte[]> generateProducer(String bootstrapServers) {
		Properties properties = new Properties();
		properties.put("key.serializer", ByteArraySerializer.class.getName());
		properties.put("value.serializer", ByteArraySerializer.class.getName());
		properties.setProperty("bootstrap.servers", bootstrapServers);
		return new KafkaProducer<>(properties);
	}

	protected void sendToKafka(byte[] bytes) {
		producer.send(new ProducerRecord<>(topic, bytes));
		producer.flush();
	}

	public abstract void send(T value);
}
