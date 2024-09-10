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

import org.apache.commons.codec.digest.DigestUtils;

import java.net.MalformedURLException;
import java.net.URISyntaxException;
import java.net.URL;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** The {@link HttpUtils} use the Qingteng http request params to get params. */
public class HttpQingtengRequestParams {
    private final String domainUrl;
    private final String appKey;
    private final String appSecret;
    private final String params;
    private final long timestamp;

    public static HttpQingtengRequestParams of(
            String domainUrl, String appKey, String appSecret, String params) {
        return new HttpQingtengRequestParams(domainUrl, appKey, appSecret, params);
    }

    private HttpQingtengRequestParams(
            String domainUrl, String appKey, String appSecret, String params) {
        this.domainUrl = checkNotNull(domainUrl);
        this.appKey = checkNotNull(appKey);
        this.appSecret = checkNotNull(appSecret);
        this.params = checkNotNull(params);
        this.timestamp = System.currentTimeMillis();
    }

    public String getDomainUrl() {
        return domainUrl;
    }

    public String getAppKey() {
        return appKey;
    }

    public String getAppSecret() {
        return appSecret;
    }

    public String getParams() {
        return params;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public String getUrl() {
        return domainUrl + params;
    }

    public String getSign() throws MalformedURLException, URISyntaxException {
        Map<String, String> map = new HashMap<>(3);
        map.put("timestamp", String.valueOf(timestamp));
        map.put("path", new URL(getUrl()).toURI().getPath());
        map.put("version", "1.0.0");
        List<String> storedKeys =
                Arrays.stream(map.keySet().toArray(new String[] {}))
                        .sorted(Comparator.naturalOrder())
                        .collect(Collectors.toList());
        final String sign =
                storedKeys.stream()
                        .map(key -> String.join("", key, map.get(key)))
                        .collect(Collectors.joining())
                        .trim()
                        .concat(appSecret);
        return DigestUtils.md5Hex(sign.getBytes()).toUpperCase();
    }

    @Override
    public String toString() {
        return "HttpQingtengRequestParams{"
                + "domainUrl='"
                + domainUrl
                + '\''
                + ", appKey='"
                + appKey
                + '\''
                + ", appSecret='"
                + appSecret
                + '\''
                + ", params='"
                + params
                + '\''
                + ", timestamp="
                + timestamp
                + '}';
    }
}
