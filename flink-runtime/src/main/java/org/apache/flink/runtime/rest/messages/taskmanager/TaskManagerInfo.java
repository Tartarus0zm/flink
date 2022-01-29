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

package org.apache.flink.runtime.rest.messages.taskmanager;

import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.instance.HardwareDescription;
import org.apache.flink.runtime.rest.messages.ResponseBody;
import org.apache.flink.runtime.rest.messages.json.ResourceIDDeserializer;
import org.apache.flink.runtime.rest.messages.json.ResourceIDSerializer;
import org.apache.flink.runtime.taskexecutor.TaskExecutor;
import org.apache.flink.util.Preconditions;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonSerialize;

import java.io.Serializable;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Objects;

/**
 * Base class containing information for a {@link TaskExecutor}.
 */
public class TaskManagerInfo implements ResponseBody, Serializable {

	public static final String FIELD_NAME_RESOURCE_ID = "id";

	public static final String FIELD_NAME_ADDRESS = "path";

	public static final String FIELD_NAME_DATA_PORT = "dataPort";

	public static final String FIELD_NAME_LAST_HEARTBEAT = "timeSinceLastHeartbeat";

	public static final String FIELD_NAME_TASK_MANAGER_LOGS = "taskManagerLogs";

	public static final String FIELD_NAME_NUMBER_SLOTS = "slotsNumber";

	public static final String FIELD_NAME_NUMBER_AVAILABLE_SLOTS = "freeSlots";

	public static final String FIELD_NAME_HARDWARE = "hardware";

	public static final String FIELD_NAME_SYS_LAB_ONLINE_DIAGNOSIS = "sysLabOnlineDiagnosis";

	//config for syslab
	private static final String CONFIG_NAME_SYS_LAB_SERVICE = "kwai.syslab.service";
	private static final String CONFIG_SYS_LAB_SERVICE_DEFAULT = "data_arch.yarn.online_compute";

	private static final long serialVersionUID = 1L;

	@JsonProperty(FIELD_NAME_RESOURCE_ID)
	@JsonSerialize(using = ResourceIDSerializer.class)
	private final ResourceID resourceId;

	@JsonProperty(FIELD_NAME_ADDRESS)
	private final String address;

	@JsonProperty(FIELD_NAME_DATA_PORT)
	private final int dataPort;

	@JsonProperty(FIELD_NAME_LAST_HEARTBEAT)
	private final long lastHeartbeat;

	@JsonProperty(FIELD_NAME_TASK_MANAGER_LOGS)
	private final String taskManagerLogs;

	@JsonProperty(FIELD_NAME_NUMBER_SLOTS)
	private final int numberSlots;

	@JsonProperty(FIELD_NAME_NUMBER_AVAILABLE_SLOTS)
	private final int numberAvailableSlots;

	@JsonProperty(FIELD_NAME_HARDWARE)
	private final HardwareDescription hardwareDescription;

	@JsonProperty(FIELD_NAME_SYS_LAB_ONLINE_DIAGNOSIS)
	private final String sysLabOnlineDiagnosisUrl;

	@JsonCreator
	public TaskManagerInfo(
			@JsonDeserialize(using = ResourceIDDeserializer.class) @JsonProperty(FIELD_NAME_RESOURCE_ID) ResourceID resourceId,
			@JsonProperty(FIELD_NAME_ADDRESS) String address,
			@JsonProperty(FIELD_NAME_DATA_PORT) int dataPort,
			@JsonProperty(FIELD_NAME_LAST_HEARTBEAT) long lastHeartbeat,
			@JsonProperty(FIELD_NAME_NUMBER_SLOTS) int numberSlots,
			@JsonProperty(FIELD_NAME_NUMBER_AVAILABLE_SLOTS) int numberAvailableSlots,
			@JsonProperty(FIELD_NAME_HARDWARE) HardwareDescription hardwareDescription) {
		this.resourceId = Preconditions.checkNotNull(resourceId);
		this.address = Preconditions.checkNotNull(address);
		this.dataPort = dataPort;
		this.lastHeartbeat = lastHeartbeat;
		this.taskManagerLogs = "https://themis-log.corp.kuaishou.com/job/log?url=http://"
			+ getHostPortByFlinkAddress()
			+ "/node/containerlogs/" + resourceId.getResourceIdString()
			+ "/" + System.getenv("HADOOP_USER_NAME");
		this.numberSlots = numberSlots;
		this.numberAvailableSlots = numberAvailableSlots;
		this.hardwareDescription = Preconditions.checkNotNull(hardwareDescription);
		this.sysLabOnlineDiagnosisUrl = "https://syslab.corp.kuaishou.com/jvmDiag/"
			+ "onlineDiagnosis/diagPanel?service="
			+ GlobalConfiguration.getConfiguration().getString(CONFIG_NAME_SYS_LAB_SERVICE,
				CONFIG_SYS_LAB_SERVICE_DEFAULT) + "&runEnv=phy&node=flink_"
			+ getHostByFlinkAddress() + "&filter=" + resourceId.getResourceIdString();
	}

	public ResourceID getResourceId() {
		return resourceId;
	}

	public String getAddress() {
		return address;
	}

	public int getDataPort() {
		return dataPort;
	}

	public long getLastHeartbeat() {
		return lastHeartbeat;
	}

	public int getNumberSlots() {
		return numberSlots;
	}

	public int getNumberAvailableSlots() {
		return numberAvailableSlots;
	}

	public HardwareDescription getHardwareDescription() {
		return hardwareDescription;
	}

	/**
	 * Assuming all NM's HTTP ports are the same.
	 */
	private String getHostPortByFlinkAddress() {
		return getHostByFlinkAddress() + ":" + System.getenv("NM_HTTP_PORT");
	}

	private String getHostByFlinkAddress() {
		try {
			URI uri = new URI(this.address);
			return uri.getHost();
		} catch (URISyntaxException e) {
			// ignore
		}
		return "UNKNOWN_HOST";
	}

	@Override
	public boolean equals(Object o) {
		if (this == o) {
			return true;
		}
		if (o == null || getClass() != o.getClass()) {
			return false;
		}
		TaskManagerInfo that = (TaskManagerInfo) o;
		return dataPort == that.dataPort &&
			lastHeartbeat == that.lastHeartbeat &&
			numberSlots == that.numberSlots &&
			numberAvailableSlots == that.numberAvailableSlots &&
			Objects.equals(resourceId, that.resourceId) &&
			Objects.equals(address, that.address) &&
			Objects.equals(hardwareDescription, that.hardwareDescription);
	}

	@Override
	public int hashCode() {
		return Objects.hash(
			resourceId,
			address,
			dataPort,
			lastHeartbeat,
			numberSlots,
			numberAvailableSlots,
			hardwareDescription);
	}
}
