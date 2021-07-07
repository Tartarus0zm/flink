package org.apache.flink.util;

import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.configuration.RestOptions;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.MalformedURLException;
import java.net.URISyntaxException;
import java.net.URL;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.flink.util.JobEnvironmentConstants.AUTHORIZATION_CENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.KEYCENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.PRODUCTION_AUTHORIZATION_CENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.PRODUCTION_JOB_RUNNTIME_DOMAIN;
import static org.apache.flink.util.JobEnvironmentConstants.PRODUCTION_KEYCENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.PRODUCTION_QINGTENG_DOMAIN_APPKEY;
import static org.apache.flink.util.JobEnvironmentConstants.PRODUCTION_QINGTENG_DOMAIN_APPSECRET;
import static org.apache.flink.util.JobEnvironmentConstants.PRODUCTION_QINGTENG_DOMAIN_URL;
import static org.apache.flink.util.JobEnvironmentConstants.QINGTENG_DOMAIN_APPKEY;
import static org.apache.flink.util.JobEnvironmentConstants.QINGTENG_DOMAIN_APPSECRET;
import static org.apache.flink.util.JobEnvironmentConstants.QINGTENG_DOMAIN_URL;
import static org.apache.flink.util.JobEnvironmentConstants.SINGAPORE_AUTHORIZATION_CENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.SINGAPORE_JOB_RUNNTIME_DOMAIN;
import static org.apache.flink.util.JobEnvironmentConstants.SINGAPORE_KEYCENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.STAGING_AUTHORIZATION_CENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.STAGING_JOB_RUNNTIME_DOMAIN;
import static org.apache.flink.util.JobEnvironmentConstants.STAGING_KEYCENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.STAGING_QINGTENG_DOMAIN_APPKEY;
import static org.apache.flink.util.JobEnvironmentConstants.STAGING_QINGTENG_DOMAIN_APPSECRET;
import static org.apache.flink.util.JobEnvironmentConstants.STAGING_QINGTENG_DOMAIN_URL;
import static org.apache.flink.util.JobEnvironmentConstants.TEST_AUTHORIZATION_CENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.TEST_JOB_RUNNTIME_DOMAIN;
import static org.apache.flink.util.JobEnvironmentConstants.TEST_KEYCENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.TEST_QINGTENG_DOMAIN_APPKEY;
import static org.apache.flink.util.JobEnvironmentConstants.TEST_QINGTENG_DOMAIN_APPSECRET;
import static org.apache.flink.util.JobEnvironmentConstants.TEST_QINGTENG_DOMAIN_URL;
import static org.apache.flink.util.JobEnvironmentConstants.US_OVERSEA_AUTHORIZATION_CENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.US_OVERSEA_JOB_RUNNTIME_DOMAIN;
import static org.apache.flink.util.JobEnvironmentConstants.US_OVERSEA_KEYCENTER_URL;
import static org.apache.flink.util.JobEnvironmentConstants.US_OVERSEA_QINGTENG_DOMAIN_APPKEY;
import static org.apache.flink.util.JobEnvironmentConstants.US_OVERSEA_QINGTENG_DOMAIN_APPSECRET;
import static org.apache.flink.util.JobEnvironmentConstants.US_OVERSEA_QINGTENG_DOMAIN_URL;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * HttpUtil used for sending http request.
 */
public class HttpUtil {

	private static final Logger LOG = LoggerFactory.getLogger(HttpUtil.class);

	private static final int readTimeout = 15000;
	private static final int connTimeout = 10000;

	public static final String CHECK_KAFKA_TOPIC_PARTITIONS_API = "/kafka-restful-service-http/api/kafka/topicconsumer/topic/topicconsumer/queryOneTopic?";
	public static final String QINGTENG_GET_BOOTSTRAPS = "/kafka-restful-service-http/api/kafka/topicconsumer/cluster/queryByCluster";

	//tuple5 is qingteng_domain_url, qingteng_domain_appkey, qingteng_domain_appsecret, authorization_center_url, keycenter_rul
	public static HashMap<String, Tuple5<String, String, String, String, String>> domainInfo = new HashMap<>();

	static {
		domainInfo.put(PRODUCTION_JOB_RUNNTIME_DOMAIN, Tuple5.of(PRODUCTION_QINGTENG_DOMAIN_URL, PRODUCTION_QINGTENG_DOMAIN_APPKEY, PRODUCTION_QINGTENG_DOMAIN_APPSECRET, PRODUCTION_AUTHORIZATION_CENTER_URL, PRODUCTION_KEYCENTER_URL));
		domainInfo.put(STAGING_JOB_RUNNTIME_DOMAIN, Tuple5.of(STAGING_QINGTENG_DOMAIN_URL, STAGING_QINGTENG_DOMAIN_APPKEY, STAGING_QINGTENG_DOMAIN_APPSECRET, STAGING_AUTHORIZATION_CENTER_URL, STAGING_KEYCENTER_URL));
		domainInfo.put(US_OVERSEA_JOB_RUNNTIME_DOMAIN, Tuple5.of(US_OVERSEA_QINGTENG_DOMAIN_URL, US_OVERSEA_QINGTENG_DOMAIN_APPKEY, US_OVERSEA_QINGTENG_DOMAIN_APPSECRET, US_OVERSEA_AUTHORIZATION_CENTER_URL, US_OVERSEA_KEYCENTER_URL));
		domainInfo.put(TEST_JOB_RUNNTIME_DOMAIN, Tuple5.of(TEST_QINGTENG_DOMAIN_URL, TEST_QINGTENG_DOMAIN_APPKEY, TEST_QINGTENG_DOMAIN_APPSECRET, TEST_AUTHORIZATION_CENTER_URL, TEST_KEYCENTER_URL));
		//singapore qingteng use same url、apkey、appsecret with production
		domainInfo.put(SINGAPORE_JOB_RUNNTIME_DOMAIN, Tuple5.of(PRODUCTION_QINGTENG_DOMAIN_URL, PRODUCTION_QINGTENG_DOMAIN_APPKEY, PRODUCTION_QINGTENG_DOMAIN_APPSECRET, SINGAPORE_AUTHORIZATION_CENTER_URL, SINGAPORE_KEYCENTER_URL));
	}

	public static String sendGet(String urlParam, String params) throws InterruptedException {
		checkNotNull(urlParam);
		checkNotNull(params);

		StringBuilder response = new StringBuilder();
		HttpURLConnection conn = null;
		BufferedReader bReader = null;
		for (int retry = 0; retry < 3; retry++) {
			try {
				URL url = new URL(urlParam + params);
				conn = (HttpURLConnection) url.openConnection();
				conn.setConnectTimeout(connTimeout);
				conn.setReadTimeout(readTimeout);
				conn.setRequestMethod("GET");
				conn.connect();

				bReader = new BufferedReader(new InputStreamReader(conn.getInputStream(), "gb2312"));
				String line;
				while ((line = bReader.readLine()) != null) {
					response.append(line);
				}

				if (conn.getResponseCode() == 200) {
					break;
				}
				Thread.sleep(500);
			} catch (MalformedURLException e) {
				LOG.warn("HttpUtil sendGet got MalformedURLException", e);
			} catch (IOException ioe) {
				LOG.warn("HttpUtil sendGet got IOException", ioe);
			} finally {
				try {
					if (bReader != null) {
						bReader.close();
					}
					if (conn != null) {
						conn.disconnect();
					}
				} catch (IOException e) {
					LOG.warn("HttpUtil sendGet got Exception", e);
				}
			}
		}

		return response.toString();
	}

	public static String sendPost(String urlParam, String params) throws InterruptedException {
		checkNotNull(urlParam);
		checkNotNull(params);

		StringBuilder response = new StringBuilder();
		HttpURLConnection conn = null;
		DataOutputStream out = null;
		BufferedReader bReader = null;
		for (int retry = 0; retry < 3; retry++) {
			try {
				URL postUrl = new URL(urlParam);
				conn = (HttpURLConnection) postUrl.openConnection();
				conn.setConnectTimeout(connTimeout);
				conn.setReadTimeout(readTimeout);
				conn.setDoOutput(true);
				conn.setDoInput(true);
				conn.setRequestMethod("POST");
				conn.setRequestProperty("Content-Type", "application/json; charset=utf-8");
				conn.connect();

				out = new DataOutputStream(conn.getOutputStream());
				out.write(params.getBytes("UTF-8"));
				out.flush();
				out.close();

				bReader = new BufferedReader(new InputStreamReader(conn.getInputStream()));
				String line;
				while ((line = bReader.readLine()) != null) {
					response.append(line);
				}

				if (conn.getResponseCode() == 200) {
					break;
				}
				Thread.sleep(500);
			} catch (MalformedURLException e) {
				LOG.warn("HttpUtil sendPost got MalformedURLException", e);
			} catch (IOException ioe) {
				LOG.warn("HttpUtil sendPost got IOException", ioe);
			} finally {
				try {
					if (bReader != null) {
						bReader.close();
					}
					if (conn != null) {
						conn.disconnect();
					}
				} catch (IOException e) {
					LOG.warn("HttpUtil sendPost got IOException", e);
				}
			}
		}

		return response.toString();
	}

	public static String qingtengHttpGet(String domain, String params) throws InterruptedException, URISyntaxException {
		checkNotNull(domain);
		checkNotNull(params);

		String domainUrl = getQingtengDomainUrl(domain);
		String appKey = getQingtengDomainAppKey(domain);
		String appSecret = getQingtengDomainAppSecret(domain);
		LOG.info("qingtengHttpGet domainUrl:{}, appKey:{}, appSecret:{}", domainUrl, appKey, appSecret);

		StringBuilder response = new StringBuilder();
		HttpURLConnection conn = null;
		BufferedReader bReader = null;
		for (int retry = 0; retry < 3; retry++) {
			try {
				conn = createQingtengConnection(domainUrl + params, appKey, appSecret);
				conn.setRequestMethod("GET");
				conn.connect();

				bReader = new BufferedReader(new InputStreamReader(conn.getInputStream(), "gb2312"));
				String line;
				while ((line = bReader.readLine()) != null) {
					response.append(line);
				}

				if (conn.getResponseCode() == 200) {
					break;
				}
				Thread.sleep(500);
			} catch (MalformedURLException e) {
				LOG.warn("HttpUtil sendGet got MalformedURLException", e);
			} catch (IOException ioe) {
				LOG.warn("HttpUtil sendGet got IOException", ioe);
			} finally {
				try {
					if (bReader != null) {
						bReader.close();
					}
					if (conn != null) {
						conn.disconnect();
					}
				} catch (IOException e) {
					LOG.warn("HttpUtil sendGet got Exception", e);
				}
			}
		}
		return response.toString();
	}

	public static String qingtengHttpPost(String domain, String urlPath, String params) throws InterruptedException, URISyntaxException {
		checkNotNull(domain);
		checkNotNull(params);

		String domainUrl = getQingtengDomainUrl(domain);
		String appKey = getQingtengDomainAppKey(domain);
		String appSecret = getQingtengDomainAppSecret(domain);
		LOG.info("qingtengHttpPost domainUrl:{}, appKey:{}, appSecret:{}", domainUrl, appKey, appSecret);

		StringBuilder response = new StringBuilder();
		HttpURLConnection conn = null;
		DataOutputStream out = null;
		BufferedReader bReader = null;
		for (int retry = 0; retry < 3; retry++) {
			try {
				conn = createQingtengConnection(domainUrl + urlPath, appKey, appSecret);
				conn.setDoOutput(true);
				conn.setDoInput(true);
				conn.setRequestMethod("POST");
				conn.setRequestProperty("Content-Type", "application/json; charset=utf-8");
				conn.connect();

				out = new DataOutputStream(conn.getOutputStream());
				out.write(params.getBytes("UTF-8"));
				out.flush();
				out.close();

				bReader = new BufferedReader(new InputStreamReader(conn.getInputStream()));
				String line;
				while ((line = bReader.readLine()) != null) {
					response.append(line);
				}

				if (conn.getResponseCode() == 200) {
					break;
				}
				Thread.sleep(500);
			} catch (MalformedURLException e) {
				LOG.warn("HttpUtil sendPost got MalformedURLException", e);
			} catch (IOException ioe) {
				LOG.warn("HttpUtil sendPost got IOException", ioe);
			} finally {
				try {
					if (bReader != null) {
						bReader.close();
					}
					if (conn != null) {
						conn.disconnect();
					}
				} catch (IOException e) {
					LOG.warn("HttpUtil sendPost got IOException", e);
				}
			}
		}
		return response.toString();
	}

	public static HttpURLConnection createQingtengConnection(String url, String appKey, String appSecret) throws IOException, URISyntaxException {
		URL postUrl = new URL(url);
		String path = postUrl.toURI().getPath();
		String timestamp = String.valueOf(System.currentTimeMillis());
		String sign = getSign(timestamp, path, appSecret);
		HttpURLConnection conn = null;
		conn = (HttpURLConnection) postUrl.openConnection();
		conn.setConnectTimeout(connTimeout);
		conn.setReadTimeout(readTimeout);
		conn.setRequestProperty("timestamp", timestamp);
		conn.setRequestProperty("version", "1.0.0");
		conn.setRequestProperty("appKey", appKey);
		conn.setRequestProperty("sign", sign);
		return conn;
	}

	private static String getSign(String timestamp, String path, String appSecret) {

		Map<String, String> map = new HashMap<>(3);
		map.put("timestamp", timestamp);
		map.put("path", path);
		map.put("version", "1.0.0");
		List<String> storedKeys = Arrays.stream(map.keySet()
			.toArray(new String[] {}))
			.sorted(Comparator.naturalOrder())
			.collect(Collectors.toList());
		final String sign = storedKeys.stream()
			.map(key -> String.join("", key, map.get(key)))
			.collect(Collectors.joining())
			.trim()
			.concat(appSecret);

		return DigestUtils.md5Hex(sign.getBytes()).toUpperCase();
	}

	private static String getQingtengDomainUrl (String domain) {
		String domainUrl = System.getenv(QINGTENG_DOMAIN_URL);
		if (StringUtils.isEmpty(domainUrl)) {
			domainUrl = domainInfo.containsKey(domain) ? domainInfo.get(domain).f0 : "";
		}
		return domainUrl;

	}

	private static String getQingtengDomainAppKey (String domain) {
		String appKey = System.getenv(QINGTENG_DOMAIN_APPKEY);
		if (StringUtils.isEmpty(appKey)) {
			appKey = domainInfo.containsKey(domain) ? domainInfo.get(domain).f1 : "";
		}
		return appKey;
	}

	private static String getQingtengDomainAppSecret (String domain) {
		String appSecret = System.getenv(QINGTENG_DOMAIN_APPSECRET);
		if (StringUtils.isEmpty(appSecret)) {
			appSecret = domainInfo.containsKey(domain) ? domainInfo.get(domain).f2 : "";
		}
		return appSecret;
	}

	public static String getAuthorizationCenterUlr() {
		String domain = System.getenv(RestOptions.JOB_RUNNTIME_DOMAIN.key());
		String authorizationCenterUrl = System.getenv(AUTHORIZATION_CENTER_URL);

		if (StringUtils.isEmpty(authorizationCenterUrl)) {
			authorizationCenterUrl = domainInfo.containsKey(domain) ? domainInfo.get(domain).f3 : "";
		}
		LOG.info("authorizationCenterUrl:{}", authorizationCenterUrl);

		return authorizationCenterUrl;
	}

	public static String getKeyCenterUrl() {
		String domain = System.getenv(RestOptions.JOB_RUNNTIME_DOMAIN.key());
		String keyCenterUrl = System.getenv(KEYCENTER_URL);

		if (StringUtils.isEmpty(keyCenterUrl)) {
			keyCenterUrl = domainInfo.containsKey(domain) ? domainInfo.get(domain).f4 : "";
		}
		LOG.info("keyCenterUrl:{}", keyCenterUrl);

		return keyCenterUrl;
	}

	private HttpUtil() {}
}
