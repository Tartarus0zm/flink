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
package org.apache.flink.metrics.kafkagateway;

import org.apache.flink.metrics.kafkagateway.proto.KafkaMessageAggProto;

import com.google.protobuf.ByteString;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.client.methods.RequestBuilder;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.zip.GZIPOutputStream;

/**
 * The client is responsible for establishing a connection with KafkaGatewayServer and sending
 * metrics to KafkaGatewayServer .
 */
public class KafkaGatewayClient {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaGatewayClient.class);
    private String contentEncoding;
    private String clientIdentity;
    private String url;
    private String uri;
    private CloseableHttpClient client;
    private RequestConfig requestConfig;
    private CloseableHttpResponse response;

    public KafkaGatewayClient(
            String contentEncoding,
            String clientIdentity,
            String url,
            String uri,
            int connectTimeout,
            int readTimeout) {
        this.contentEncoding = contentEncoding;
        this.clientIdentity = clientIdentity;
        this.url = url;
        this.uri = uri;
        this.client = HttpClients.createDefault();
        this.requestConfig =
                RequestConfig.custom()
                        .setConnectTimeout(connectTimeout)
                        .setSocketTimeout(readTimeout)
                        .build();
    }

    private byte[] compressGzip(byte[] data) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (GZIPOutputStream out = new GZIPOutputStream(bos)) {
            out.write(data);
            out.flush();
        }
        return bos.toByteArray();
    }

    public boolean send(List<String> jsonList, String topicName) throws IOException {
        KafkaMessageAggProto.KafkaMessageAgg.Builder builder =
                KafkaMessageAggProto.KafkaMessageAgg.newBuilder();
        for (String s : jsonList) {
			builder.addMessages(ByteString.copyFromUtf8(s));
        }
        KafkaMessageAggProto.KafkaMessageAgg kafkaMessageAgg = builder.build();

        RequestBuilder requestBuilder = RequestBuilder.post();
        HttpUriRequest request =
                requestBuilder
                        .setUri(url + uri)
                        .setConfig(requestConfig)
                        .addHeader("X-Client", clientIdentity)
                        .addHeader("Content-Encoding", contentEncoding)
                        .addHeader("Content-Type", "application/proto")
                        .addHeader("X-Kafka-Topic-Key", topicName)
                        .setEntity(new ByteArrayEntity(compressGzip(kafkaMessageAgg.toByteArray())))
                        .build();
        response = client.execute(request);
        String statusLine = response.getStatusLine().toString();
        String result = EntityUtils.toString(response.getEntity());
        if (200 == response.getStatusLine().getStatusCode()) {
            return true;
        } else {
            LOG.warn(
                    "KafkaGateway client send Exception {}, {}.", statusLine, result);
        }
        return false;
    }

    public CloseableHttpResponse get() throws IOException {
        RequestBuilder requestBuilder = RequestBuilder.get();
        HttpUriRequest request = requestBuilder.setUri(url + uri).setConfig(requestConfig).build();
        response = client.execute(request);
        return response;
    }

    public void close() throws IOException {
        if (null != response) {
            response.close();
        }
        if (null != client) {
            client.close();
        }
    }
}
