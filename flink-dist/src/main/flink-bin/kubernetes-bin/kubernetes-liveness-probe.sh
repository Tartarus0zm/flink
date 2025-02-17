#!/usr/bin/env bash
################################################################################
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

bin=$(dirname "$0")
bin=$(
    cd "$bin"
    pwd
)

export CLUSTER_COMPONENT=jobmanager

. "$bin"/config.sh

FLINK_LOG_DIR=$(eval "echo $FLINK_LOG_DIR")
echo "FLINK_LOG_DIR: $FLINK_LOG_DIR"
if [ ! -d "$FLINK_LOG_DIR" ]; then
    mkdir -p "${FLINK_LOG_DIR}"
fi
FLINK_LOG_PREFIX="${FLINK_LOG_DIR}/liveness-probe"
out="${FLINK_LOG_PREFIX}.out"
err="${FLINK_LOG_PREFIX}.err"
exec 2>>"${err}"

if [ ! -d "$LOCAL_DIRS" ]; then
    mkdir -p "$LOCAL_DIRS"
fi

rest_port_file="$LOCAL_DIRS/rest-port"
rest_port=0
if [ -f "$rest_port_file" ]; then
    rest_port=$(cat "$rest_port_file")
fi

# Check whether the process is alive
request_url="http://localhost:$rest_port/overview"
request_status=0
curl --fail -s -o /dev/null --max-time "$JOB_MANAGER_LIVENESS_PROBE_TIMEOUT_SECONDS" "$request_url" || request_status=$?

result="Liveness probe request $request_url exits with $request_status"
if [ "$request_status" != 0 ]; then
    echo "$(date) $result" >>"$out"
else
    echo "$(date) $result" >"$out"
fi

exit "$request_status"
