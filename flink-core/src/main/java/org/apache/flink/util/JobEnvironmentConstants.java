package org.apache.flink.util;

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
	public static final String SINGAPORE_JOB_RUNNTIME_DOMAIN = "singapore";

	public static final String QINGTENG_DOMAIN_URL = "qingteng.domain.url";
	public static final String STAGING_QINGTENG_DOMAIN_URL = "http://themis-gateway.staging.internal";
	public static final String PRODUCTION_QINGTENG_DOMAIN_URL = "http://themis-gateway.internal";
	public static final String US_OVERSEA_QINGTENG_DOMAIN_URL = "http://themis-gateway-oversea.internal";
	public static final String TEST_QINGTENG_DOMAIN_URL = "http://themis-gateway.test.internal";

	public static final String QINGTENG_DOMAIN_APPKEY = "qingteng.domain.appkey";
	public static final String STAGING_QINGTENG_DOMAIN_APPKEY = "92B537EE44A74841895A0DF33CA6144C";
	public static final String PRODUCTION_QINGTENG_DOMAIN_APPKEY = "B366E5D216494AF18C1D653AED121F40";
	public static final String US_OVERSEA_QINGTENG_DOMAIN_APPKEY = "3F967A624CCA4E31BD62AFA1D1F77619";
	public static final String TEST_QINGTENG_DOMAIN_APPKEY = "D9D9BA1CC9F44F729A62950DF31DE291";

	public static final String QINGTENG_DOMAIN_APPSECRET = "qingteng.domain.appsecret";
	public static final String STAGING_QINGTENG_DOMAIN_APPSECRET = "A503919AB0C44B8F89410F1E32CF8106";
	public static final String PRODUCTION_QINGTENG_DOMAIN_APPSECRET = "7A8E6A5432BB4C0DB29D47574B9B8898";
	public static final String US_OVERSEA_QINGTENG_DOMAIN_APPSECRET = "A79CB22C1FAA44D7B20456B934C3BA2E";
	public static final String TEST_QINGTENG_DOMAIN_APPSECRET = "9867162EF1A240A697F424D204748FEB";

	public static final String  AUTHORIZATION_CENTER_URL = "authorization.center.url";
	public static final String  PRODUCTION_AUTHORIZATION_CENTER_URL = "http://dsc-auth.internal/dp/auth/kafka/api/authenticate";
	public static final String  STAGING_AUTHORIZATION_CENTER_URL = "http://dsc-auth.staging.internal/dp/auth/kafka/api/authenticate";
	public static final String  TEST_AUTHORIZATION_CENTER_URL = "http://rc-dsc-auth.internal/dp/auth/kafka/api/authenticate";
	public static final String  US_OVERSEA_AUTHORIZATION_CENTER_URL = "http://dsc-auth-us.internal/dp/auth/kafka/api/authenticate";
	public static final String  SINGAPORE_AUTHORIZATION_CENTER_URL = "http://dsc-auth-sgp.internal/dp/auth/kafka/api/authenticate";

	public static final String KEYCENTER_URL = "keycenter.url";
	public static final String PRODUCTION_KEYCENTER_URL = "http://yz.infra-keycenter-gateway.internal";
	public static final String STAGING_KEYCENTER_URL = "http://kc-gateway.staging.kuaishou.com";
	public static final String TEST_KEYCENTER_URL = "http://kc-gateway.test.gifshow.com";
	public static final String US_OVERSEA_KEYCENTER_URL = "http://us.infra-keycenter-gateway.internal";
	public static final String SINGAPORE_KEYCENTER_URL = "http://kc-gateway-sgp.internal";
}
