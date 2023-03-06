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

package org.apache.flink.configuration;

/**
 * The environment variables.
 */
public class ConfigKeys {

	// ------------------------------------------------------------------------
	//  Environment variable names
	// ------------------------------------------------------------------------

	/** Do not change any system environment parameters. */
	public static final String ENV_KUAISHOU_YARN_QUEUE = "KUAISHOU_BIGDATA_YARN_QUEUE";

	public static final String ENV_KUAISHOU_APP_NAME = "ENV_KUAISHOU_BIGDATA_APPNAME";

	public static final String KUAISHOU_APP_NAME = "KUAISHOU_BIGDATA_APPNAME";

	public static final String HADOOP_USERNAME = "HADOOP_USER_NAME";

	public static final String KUAISHOU_APPID = "KUAISHOU_BIGDATA_APPID";

	public static final String ENV_KUAISHOU_FLINK_START_ACCELERATION = "ENV_KUAISHOU_FLINK_START_ACCELERATION";

	public static final String ENV_KUAISHOU_CPU = "ENV_KUAISHOU_CPU";

	public static final String KUAISHOU_CLUSTER = "yarn.resourcemanager.cluster-id";

	// ------------------------------------------------------------------------

	/** Private constructor to prevent instantiation. */
	private ConfigKeys() {}
}
