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
USAGE="Usage: kubernetes-init-container.sh jobmanger|taskmanager"

bin=$(dirname "$0")
bin=$(
    cd "$bin"
    pwd
)

export CLUSTER_COMPONENT=$1
if [[ "$CLUSTER_COMPONENT" != "jobmanager" && "$CLUSTER_COMPONENT" != "taskmanager" ]]; then
    echo "Unknown cluster component $CLUSTER_COMPONENT. $USAGE"
    exit 1
fi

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

if [ ! -d "$LOCAL_DIRS" ]; then
    mkdir -p "$LOCAL_DIRS"
    echo "mkdir appcache dir $LOCAL_DIRS"
fi

getFileFromCacheAgent "$JOB_JARS" "$LOCAL_DIRS"

if [ "$APPLICATION_CLASSPATH_USER_ARTIFACTS_ENABLED" = "true" ]; then
    if [ ! -d "$USER_JARS_DIR" ]; then
        mkdir -p "$USER_JARS_DIR"
        echo "mkdir user jars dir $USER_JARS_DIR"
    fi

    getFileFromCacheAgent "$USER_JARS" "$USER_JARS_DIR"
fi

if [[ $INIT_CONTAINER_PROCESS_MODE = "DEBUG" ]]; then
    echo "DEBUG mode"
    while true; do
        sleep 36000
    done
fi
