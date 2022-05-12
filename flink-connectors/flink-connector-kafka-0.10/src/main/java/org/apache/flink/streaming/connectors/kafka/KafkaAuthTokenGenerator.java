package org.apache.flink.streaming.connectors.kafka;

import org.apache.kafka.common.security.auth.KsAuthTokenGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.flink.streaming.connectors.kafka.internals.authorization.KafkaAuthorizationConstants.TOKEN;

/**KafkaAuthTokenGenerator is used to get token.*/
public class KafkaAuthTokenGenerator implements KsAuthTokenGenerator {
	private static final Logger LOG = LoggerFactory.getLogger(KafkaAuthTokenGenerator.class);

	@Override
	public String getToken() {
		String token = "";
		try {
			token = System.getenv(TOKEN);
		} catch (Exception e) {
			LOG.warn("KafkaAuthTokenGenerator got token exception", e);
		}
		return token;
	}
}
