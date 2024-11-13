#!/usr/bin/env bash
################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

getHdfsFileCheckSum() {
    local hdfs_url=$1
    local result=$(hdfs dfs -checksum "$hdfs_url" | grep -oE '[0-9a-f]{56}' | cut -c 25-)
    (echo >&2 hdfs dfs -checksum "$hdfs_url" "result checksum: $result")
    echo "$result"
}

getFileFromCacheAgent() {
    retry=0
    IFS=',' read -ra jobJarArtifacts <<<"$JOB_JARS"
    for jobJarArtifact in "${jobJarArtifacts[@]}"; do
        IFS='@' read -r request_url checksum <<<"$jobJarArtifact"
        if [ "$CACHE_AGENT_STORE_TYPE" = "$CACHE_AGENT_STORE_TYPE_HDFS" ]; then
            checksum=$(getHdfsFileCheckSum "$request_url")
        fi
        jar_name=$(basename "$request_url")
        app_id=$(echo "$_FLINK_POD_NAME" | grep -o 'application-[0-9]\+-[0-9]\+')
        request_body="{\"applicationId\":\"$app_id\",\"podName\":\"$_FLINK_POD_NAME\",\"user\":\"$HADOOP_USER_NAME\",\"storeType\":\"$CACHE_AGENT_STORE_TYPE\",\"visibility\":\"$CACHE_AGENT_VISIBILITY\",\"requestUrl\":\"$request_url\",\"checkSum\":\"$checksum\",\"linkName\":\"$jar_name\",\"targetDir\":\"$LOCAL_DIRS\",\"resourceType\":\"$CACHE_AGENT_RESOURCE_TYPE\"}"
        echo "request body: $request_body"

        code_regex='"code":([0-9]+)'
        code="-1"
        # Send a POST request to get the kws sign
        echo curl -X POST -H "Content-Type: $CACHE_AGENT_HTTP_REQUEST_PROPERTY" -d "$request_body" "$CACHE_AGENT_ADDRESS"
        while [[ $retry -lt "$CACHE_AGENT_HTTP_RETRY_TIMES" ]]; do
            response=$(curl -X POST -H "Content-Type: $CACHE_AGENT_HTTP_REQUEST_PROPERTY" -d "$request_body" "$CACHE_AGENT_ADDRESS")
            echo "response $retry: $response"
            if [[ $response =~ $code_regex ]]; then
                code=${BASH_REMATCH[1]}
                if [ "$code" = "0" ]; then
                    break
                fi
            fi
            sleep 0.5
            retry=$((retry + 1))
        done
    done
}

bin=$(dirname "$0")
bin=$(
    cd "$bin"
    pwd
)

export CLUSTER_COMPONENT=jobmanager

. "$bin"/config.sh

log_setting=(-Dlog.file="$log" -Dlog4j.configuration=file:"$FLINK_CONF_DIR"/log4j.properties -Dlog4j.configurationFile=file:"$FLINK_CONF_DIR"/log4j.properties -Dlogback.configurationFile=file:"$FLINK_CONF_DIR"/logback.xml)

FLINK_LOG_DIR=$(eval "echo $FLINK_LOG_DIR")
echo "FLINK_LOG_DIR: $FLINK_LOG_DIR"
mkdir -p "${FLINK_LOG_DIR}"

FLINK_LOG_PREFIX="${FLINK_LOG_DIR}/init-container"
out="${FLINK_LOG_PREFIX}.out"

if [ "${STD_REDIRECT_TO_FILE}" == "true" ]; then
  # disable console appender to avoid redundant logs in out file
  log_setting=("-Dconsole.log.level=OFF" "${log_setting[@]}")
  exec 1>"${out}" 2>&1
fi

mkdir -p "${LOCAL_DIRS}"
echo "mkdir appcache dir $LOCAL_DIRS"

getFileFromCacheAgent

if [[ $INIT_CONTAINER_PROCESS_MODE = "DEBUG" ]]; then
    echo "DEBUG mode"
    while true; do
        sleep 36000
    done
fi
