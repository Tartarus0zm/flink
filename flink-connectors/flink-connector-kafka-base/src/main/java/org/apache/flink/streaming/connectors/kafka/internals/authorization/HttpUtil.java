package org.apache.flink.streaming.connectors.kafka.internals.authorization;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.MalformedURLException;
import java.net.URL;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * HttpUtil used for sending http request.
 */
public class HttpUtil {

	private static final Logger LOG = LoggerFactory.getLogger(HttpUtil.class);

	private static final int readTimeout = 15000;
	private static final int connTimeout = 10000;

	public static final String QINGTENG_KAFKA_CLUSTER_URL = "https://api-qingteng.corp.kuaishou.com/api/internal/kafka/broker";
	public static final String AUTHORIZATION_CENTER_URL = "http://dsc-auth.internal/dp/auth/kafka/api/authenticate";
	public static final String KEY_CENTER_URL = "http://yz.infra-keycenter-gateway.internal";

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

	private HttpUtil() {}
}
