package org.apache.flink.runtime.util;

import com.google.gson.Gson;
import org.apache.flink.runtime.JobExceptionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

public class KafkaJobExceptionSender extends KafkaSender<JobExceptionInfo> {
	private static final Logger LOG = LoggerFactory.getLogger(KafkaJobExceptionSender.class);

	private final Gson gson;

	public KafkaJobExceptionSender(String bootstrapServers, String topic) {
		super(bootstrapServers, topic);
		this.gson = new Gson();
	}

	@Override
	public void send(JobExceptionInfo exceptionInfo) {
		String exceptionInfoStr = gson.toJson(exceptionInfo);
		LOG.debug("Send job exception info to kafka: {}.", exceptionInfoStr);
		sendToKafka(gson.toJson(exceptionInfo).getBytes(StandardCharsets.UTF_8));
	}
}
