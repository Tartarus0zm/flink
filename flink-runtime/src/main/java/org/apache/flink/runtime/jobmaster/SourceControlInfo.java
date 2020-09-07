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

import org.apache.flink.runtime.dispatcher.DynamicConfig;

import java.util.Objects;

/**
 * Unified entryPoint for master to control sources.
 * Define member here and call Execution's triggerSourceControl function, then get it in the source for control.
 * All null members should be ignored in the sources.
 */
public class SourceControlInfo implements java.io.Serializable {
	static final long serialVersionUID = 1L;

	// scopeId very likely flink jobId
	private String scopeId;
	private DynamicConfig key;
	private String value;

	public SourceControlInfo(String scopeId, DynamicConfig key, String value) {
		this.scopeId = scopeId;
		this.key = key;
		this.value = value;
	}

	public String getScopeId() {
		return scopeId;
	}

	public void setScopeId(String scopeId) {
		this.scopeId = scopeId;
	}

	public DynamicConfig getKey() {
		return key;
	}

	public void setKey(DynamicConfig key) {
		this.key = key;
	}

	public String getValue() {
		return value;
	}

	public void setValue(String value) {
		this.value = value;
	}

	@Override
	public boolean equals(Object o) {
		if (this == o) {
			return true;
		}
		if (o == null || getClass() != o.getClass()) {
			return false;
		}
		SourceControlInfo that = (SourceControlInfo) o;
		return Objects.equals(scopeId, that.getScopeId()) && key == that.getKey()
			&& Objects.equals(value, that.getValue());
	}

	@Override
	public int hashCode() {
		return Objects.hash(value);
	}

	@Override
	public String toString() {
		return "SourceControlInfo{" +
			"scopeId =" + scopeId +
			", key = " + key.name() +
			", value = " + value +
			'}';
	}
}
