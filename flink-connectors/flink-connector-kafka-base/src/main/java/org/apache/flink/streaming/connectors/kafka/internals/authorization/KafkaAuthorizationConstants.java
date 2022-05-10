package org.apache.flink.streaming.connectors.kafka.internals.authorization;

/**KafkaAuthorizationConstants define the constant for kafka topic authorization.*/
public class KafkaAuthorizationConstants {

	public static final String PRINCIPAL = "kuaishou.bigdata.job.authc.principal";
	public static final String TOKEN = "kuaishou.bigdata.job.authc.token";
	public static final String REALUSER = "kuaishou.bigdata.job.realuser";
	public static final String GROUPID = "kuaishou.bigdata.job.group.id";
	public static final String AUTHTYPE = "kuaishou.bigdata.job.authz.type";
	public static final String TOKEN_GENERATOR = "kuaishou.authorize.token.generator";
}
