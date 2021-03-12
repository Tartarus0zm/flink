package org.apache.flink.runtime.util;

import org.apache.flink.configuration.ConfigConstants;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

public class PingPongExecutorService {

	public static final ScheduledExecutorService scheduledExecutorService =
		Executors.newScheduledThreadPool(getThreadSize(), new ExecutorThreadFactory("ping-pong-pool"));

	private static int getThreadSize() {
		String threadSize = System.getenv(ConfigConstants.KWAI_FLINK_PING_PONG_THREAD_SIZE_KEY);
		if (threadSize != null) {
			try {
				int threadPoolSize = Integer.parseInt(threadSize);
				if (threadPoolSize > 0) {
					return threadPoolSize;
				}
			} catch (NumberFormatException e) {
				//ignore
			}
		}
		return ConfigConstants.KWAI_FLINK_PING_PONG_THREAD_SIZE_DEFAULT;
	}
}
