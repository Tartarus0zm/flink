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

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;

import static org.assertj.core.api.Assertions.assertThat;

/** Test of {@link HttpUtils}. */
class HttpUtilsTest {
    @Test
    void sendPost() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
        String response = "Hello world!";
        server.createContext(
                "/",
                httpExchange -> {
                    httpExchange.sendResponseHeaders(200, response.length());
                    OutputStream os = httpExchange.getResponseBody();
                    os.write(response.getBytes());
                    os.close();
                });
        server.setExecutor(null); // 使用默认的线程池
        server.start();

        String result = HttpUtils.sendPost("http://localhost:" + server.getAddress().getPort(), "");
        assertThat(response).isEqualTo(result);

        server.stop(0);
    }
}
