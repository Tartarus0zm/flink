/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.util;

import org.apache.flink.configuration.KwaiOptions;
import org.apache.flink.configuration.ReadableConfig;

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

import static org.apache.flink.util.Preconditions.checkNotNull;

/** HttpUtil used for sending http request. */
public class HttpUtils {
    private static final Logger LOG = LoggerFactory.getLogger(HttpUtils.class);
    private static final HttpRequestParams DEFAULT_HTTP_REQUEST_PARAMS = new HttpRequestParams();

    public static String sendPost(String urlParam, String params) throws InterruptedException {
        return sendPost(urlParam, params, DEFAULT_HTTP_REQUEST_PARAMS);
    }

    public static String sendPost(
            String urlParam, String params, HttpRequestParams httpRequestParams)
            throws InterruptedException {
        checkNotNull(urlParam);
        checkNotNull(params);

        StringBuilder response = new StringBuilder();
        HttpURLConnection conn = null;
        DataOutputStream out = null;
        BufferedReader bReader = null;
        for (int retry = 0; retry < httpRequestParams.getRetryTimes(); retry++) {
            try {
                URL postUrl = new URL(urlParam);
                conn = (HttpURLConnection) postUrl.openConnection();
                conn.setConnectTimeout(httpRequestParams.getHttpConnTimeout());
                conn.setReadTimeout(httpRequestParams.getHttpReadTimeout());

                conn.setDoOutput(true);
                conn.setDoInput(true);
                conn.setRequestMethod("POST");
                conn.setRequestProperty("Content-Type", httpRequestParams.getRequestPropertyV());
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

                LOG.debug("response code of POST request {}", conn.getResponseCode());
                if (conn.getResponseCode() == 200) {
                    break;
                }
                Thread.sleep(httpRequestParams.getRetryWait());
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

    public static String sendQingtengHttpGet(
            String domain, ReadableConfig flinkConfig, String param) throws InterruptedException {
        return sendQingtengHttpGet(
                HttpQingtengRequestParams.of(
                        getQingtengDomainUrl(domain, flinkConfig),
                        getQingtengDomainAppKey(domain, flinkConfig),
                        getQingtengDomainAppSecret(domain, flinkConfig),
                        param));
    }

    public static String sendQingtengHttpGet(HttpQingtengRequestParams qingtengRequestParams)
            throws InterruptedException {
        return sendQingtengHttpGet(qingtengRequestParams, DEFAULT_HTTP_REQUEST_PARAMS);
    }

    public static String sendQingtengHttpGet(
            HttpQingtengRequestParams qingtengRequestParams, HttpRequestParams httpRequestParams)
            throws InterruptedException {
        checkNotNull(qingtengRequestParams);
        LOG.info("kwai Kafka HttpQingtengRequestParams : {}", qingtengRequestParams);

        StringBuilder response = new StringBuilder();
        HttpURLConnection conn = null;
        BufferedReader bReader = null;
        for (int retry = 0; retry < httpRequestParams.getRetryTimes(); retry++) {
            try {
                conn = createQingtengConnection(qingtengRequestParams, httpRequestParams);
                conn.setRequestMethod("GET");
                conn.connect();

                bReader =
                        new BufferedReader(new InputStreamReader(conn.getInputStream(), "gb2312"));
                String line;
                while ((line = bReader.readLine()) != null) {
                    response.append(line);
                }
                LOG.debug("response code of qingteng GET request {}", conn.getResponseCode());
                if (conn.getResponseCode() == 200) {
                    break;
                }
                Thread.sleep(httpRequestParams.getRetryWait());
            } catch (MalformedURLException | URISyntaxException e) {
                LOG.warn("HttpUtil sendGet got MalformedURLException|URISyntaxException", e);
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

    public static HttpURLConnection createQingtengConnection(
            HttpQingtengRequestParams qingtengRequestParams, HttpRequestParams httpRequestParams)
            throws URISyntaxException, IOException {
        URL postUrl = new URL(qingtengRequestParams.getUrl());
        HttpURLConnection conn = (HttpURLConnection) postUrl.openConnection();
        conn.setConnectTimeout(httpRequestParams.getHttpConnTimeout());
        conn.setReadTimeout(httpRequestParams.getHttpReadTimeout());
        conn.setRequestProperty("timestamp", String.valueOf(qingtengRequestParams.getTimestamp()));
        conn.setRequestProperty("version", "1.0.0");
        conn.setRequestProperty("appKey", qingtengRequestParams.getAppKey());
        conn.setRequestProperty("sign", qingtengRequestParams.getSign());
        return conn;
    }

    public static String getQingtengDomainUrl(String domain, ReadableConfig flinkConfig) {
        if (flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_URL) != null) {
            return flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_URL);
        }
        return flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_URL_MAP).get(domain);
    }

    public static String getQingtengDomainAppKey(String domain, ReadableConfig flinkConfig) {
        if (flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_APP_KEY) != null) {
            return flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_APP_KEY);
        }
        return flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_APP_KEY_MAP).get(domain);
    }

    public static String getQingtengDomainAppSecret(String domain, ReadableConfig flinkConfig) {
        if (flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_APP_SECRET) != null) {
            return flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_APP_SECRET);
        }
        return flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_APP_SECRET_MAP).get(domain);
    }

    public static String getAuthorizationCenterUlr(String domain, ReadableConfig flinkConfig) {
        if (flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_AUTHORIZATION_CENTER_URL) != null) {
            return flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_AUTHORIZATION_CENTER_URL);
        }
        return flinkConfig
                .get(KwaiOptions.KWAI_QINGTENG_DOMAIN_AUTHORIZATION_CENTER_URL_MAP)
                .get(domain);
    }

    public static String getKeyCenterUrl(String domain, ReadableConfig flinkConfig) {
        if (flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_KEYCENTER_URL) != null) {
            return flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_KEYCENTER_URL);
        }
        return flinkConfig.get(KwaiOptions.KWAI_QINGTENG_DOMAIN_KEYCENTER_URL_MAP).get(domain);
    }
}
