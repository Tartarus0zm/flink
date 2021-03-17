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

package org.apache.flink.runtime.rest.handler.dynamicconfig;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.rest.messages.ResponseBody;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * All Dynamic configInfo.
 */
public class DynamicConfigInfo extends ArrayList<String> implements ResponseBody {

	private static final long serialVersionUID = -1170348873871206964L;

	public DynamicConfigInfo() {
	}

	public DynamicConfigInfo(int initialCapacity) {
		super(initialCapacity);
	}

	public static DynamicConfigInfo from(ConcurrentHashMap<String, ConcurrentHashMap<String, String>> config) {
		DynamicConfigInfo dynamicConfigInfo = new DynamicConfigInfo(config.size());
		for (Map.Entry<String, ConcurrentHashMap<String, String>> entry: config.entrySet()) {
			String scopeId = entry.getKey();
			Map<String, String> kv = entry.getValue();
			for (Map.Entry<String, String> data: kv.entrySet()) {
				Map<String, String> map = new HashMap<>();
				map.put("scopeId", scopeId);
				map.put("key", data.getKey());
				map.put("value", data.getValue());
				dynamicConfigInfo.add(map.toString());
			}
		}
		return dynamicConfigInfo;
	}
}
