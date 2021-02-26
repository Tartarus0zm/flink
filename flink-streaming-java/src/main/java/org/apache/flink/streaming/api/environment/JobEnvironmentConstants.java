package org.apache.flink.streaming.api.environment;

/**
 * This class contains all constants for the config of job environment. That includes the configuration keys and
 * the default values.
 */
public class JobEnvironmentConstants {

	public static final String JOB_RUNNTIME_DOMAIN = "job.runntime.domain";
	public static final String STAGING_JOB_RUNNTIME_DOMAIN = "staging";
	public static final String PRODUCTION_JOB_RUNNTIME_DOMAIN = "production";
	public static final String US_OVERSEA_JOB_RUNNTIME_DOMAIN = "us-oversea";
	public static final String TEST_JOB_RUNNTIME_DOMAIN = "test";

	public static final String QINGTENG_DOMAIN_URL = "qingteng.domain.url";
	public static final String STAGING_QINGTENG_DOMAIN_URL = "http://themis-gateway.staging.internal";
	public static final String PRODUCTION_QINGTENG_DOMAIN_URL = "http://themis-gateway.internal";
	public static final String US_OVERSEA_QINGTENG_DOMAIN_URL = "";
	public static final String TEST_QINGTENG_DOMAIN_URL = "http://themis-gateway.test.internal";

	public static final String QINGTENG_DOMAIN_APPKEY = "qingteng.domain.appkey";
	public static final String STAGING_QINGTENG_DOMAIN_APPKEY = "92B537EE44A74841895A0DF33CA6144C";
	public static final String PRODUCTION_QINGTENG_DOMAIN_APPKEY = "B366E5D216494AF18C1D653AED121F40";
	public static final String US_OVERSEA_QINGTENG_DOMAIN_APPKEY = "";
	public static final String TEST_QINGTENG_DOMAIN_APPKEY = "D9D9BA1CC9F44F729A62950DF31DE291";

	public static final String QINGTENG_DOMAIN_APPSECRET = "qingteng.domain.appsecret";
	public static final String STAGING_QINGTENG_DOMAIN_APPSECRET = "A503919AB0C44B8F89410F1E32CF8106";
	public static final String PRODUCTION_QINGTENG_DOMAIN_APPSECRET = "7A8E6A5432BB4C0DB29D47574B9B8898";
	public static final String US_OVERSEA_QINGTENG_DOMAIN_APPSECRET = "";
	public static final String TEST_QINGTENG_DOMAIN_APPSECRET = "9867162EF1A240A697F424D204748FEB";
}
