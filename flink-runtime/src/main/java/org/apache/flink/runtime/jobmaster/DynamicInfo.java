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

package org.apache.flink.runtime.jobmaster;

import java.util.Objects;

/**
 * Unified entryPoint for dynamic info. It can be used by both flink system and users.
 * For flink system, it transferred to SourceFunction's triggerSourceControl method.
 * Note: All null members should be ignored in the sources.
 * For users, it can be accessed by RichFunction's getRuntime method.
 */
public class DynamicInfo implements java.io.Serializable {
	static final long serialVersionUID = 1L;

	// scopeId very likely flink jobId
	private final String scopeId;
	private final String key;
	private final String value;

	public DynamicInfo(String scopeId, String key, String value) {
		this.scopeId = scopeId;
		this.key = key;
		this.value = value;
	}

	public String getScopeId() {
		return scopeId;
	}

	public String getKey() {
		return key;
	}

	public String getValue() {
		return value;
	}

	@Override
	public boolean equals(Object o) {
		if (this == o) {
			return true;
		}
		if (o == null || getClass() != o.getClass()) {
			return false;
		}
		DynamicInfo that = (DynamicInfo) o;
		return Objects.equals(scopeId, that.scopeId) &&
			Objects.equals(key, that.key) &&
			Objects.equals(value, that.value);
	}

	@Override
	public int hashCode() {
		return Objects.hash(scopeId, key, value);
	}

	@Override
	public String toString() {
		return "DynamicInfo{" +
			"scopeId='" + scopeId + '\'' +
			", key='" + key + '\'' +
			", value='" + value + '\'' +
			'}';
	}
}
