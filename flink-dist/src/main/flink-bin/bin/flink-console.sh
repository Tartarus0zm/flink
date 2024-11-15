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

initKwsEnv() {
    # If enable kws export KWS_CREDENTIAL to env
    if [[ $SWITCH_KWS_ENABLE = "true" ]]; then
        kws_lock="$LOCAL_DIRS/kws-credential.lock"
        kws_credential_cache="$LOCAL_DIRS/kws-credential.txt"
        if [[ -f "$kws_credential_cache" ]]; then
            export KWS_SERVICE_CREDENTIAL=$(eval cat "$kws_credential_cache")
            echo "Export cache KWS_CREDENTIAL: $KWS_SERVICE_CREDENTIAL"
            return
        fi

        # Create file lock
        if [[ ${flock_exist} -eq 0 ]]; then
            exec 300>"$kws_lock"
            flock 300

            if [[ -f "$kws_credential_cache" ]]; then
                export KWS_SERVICE_CREDENTIAL=$(eval cat "$kws_credential_cache")
                echo "Export cache after lock, KWS_CREDENTIAL: $KWS_SERVICE_CREDENTIAL"

                # Release file lock
                [[ ${flock_exist} -eq 0 ]] && flock -u 300 && exec 300>&-
                return
            fi
        fi

        platform="FLINK"
        pod_ip=$_POD_IP_ADDRESS
        request_body="{\"catalog\": \"$KWS_SERVICE_CATALOG\", \"sn\": \"$KWS_SERVICE_NAME\", \"ip\": \"$pod_ip\", \"platform\": \"$platform\"}"
        echo "request_body: $request_body"

        region="HB1"
        if [[ -n "$KWS_SERVICE_REGION" ]]; then
            region="$KWS_SERVICE_REGION"
        fi
        # Add config kauth region path
        for key in "${!DEFAULT_KWS_AUTH_PATH[@]}" ; do
            KWS_CONFIG_AUTH_PATH["$key"]="${DEFAULT_KWS_AUTH_PATH[$key]}"
        done

        region_path="${KWS_CONFIG_AUTH_PATH[$region]}"
        echo "The request url: $KWS_AUTH_ADDRESS$region_path"

        response=""
        retry=0
        code_regex='"code":([0-9]+)'
        code="-1"
        # Send a POST request to get the kws sign
        while [[ $retry -lt 3 ]]; do
            response=$(curl -s -X POST -H "Content-Type: application/json; charset=utf-8" -d "$request_body" "$KWS_AUTH_ADDRESS$region_path")
            echo "response $retry: $response"
            if [[ $response =~ $code_regex ]]; then
                code=${BASH_REMATCH[1]}
                if [ "$code" = "0" ]; then
                    break
                fi
            fi
            sleep 0.5
            retry=$((retry+1))
        done

        credential_regex='"credential":"([^"]*)"'
        credential=""
        if [[ "$code" = "0" ]]; then
            if [[ $response =~ $credential_regex ]]; then
                credential=${BASH_REMATCH[1]}
            fi
        fi

        export KWS_SERVICE_CREDENTIAL="$credential"
        echo "KWS_CREDENTIAL: $KWS_SERVICE_CREDENTIAL"

        if [[ -z "$KWS_SERVICE_CREDENTIAL" && "$KWS_FAST_FAIL" = "true" ]]; then
            echo "Get kws credential failed"
            exit
        fi

        echo "$KWS_SERVICE_CREDENTIAL" > "$kws_credential_cache"
        # Release file lock
        [[ ${flock_exist} -eq 0 ]] && flock -u 300 && exec 300>&-
    fi
}

# Start a Flink service as a console application. Must be stopped with Ctrl-C
# or with SIGTERM by kill or the controlling process.
USAGE="Usage: flink-console.sh (taskexecutor|zookeeper|historyserver|standalonesession|standalonejob|kubernetes-session|kubernetes-application|kubernetes-taskmanager|sql-gateway) [args]"

SERVICE=$1
ARGS=("${@:2}") # get remaining arguments as array

# export system env to the progress
source /etc/profile

export HADOOP_HOME=/opt/hadoop
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export HADOOP_CLASSPATH=`$HADOOP_HOME/bin/hadoop classpath`

bin=`dirname "$0"`
bin=`cd "$bin"; pwd`

. "$bin"/config.sh

case $SERVICE in
    (taskexecutor)
        CLASS_TO_RUN=org.apache.flink.runtime.taskexecutor.TaskManagerRunner
    ;;

    (historyserver)
        CLASS_TO_RUN=org.apache.flink.runtime.webmonitor.history.HistoryServer
    ;;

    (zookeeper)
        CLASS_TO_RUN=org.apache.flink.runtime.zookeeper.FlinkZooKeeperQuorumPeer
    ;;

    (standalonesession)
        CLASS_TO_RUN=org.apache.flink.runtime.entrypoint.StandaloneSessionClusterEntrypoint
    ;;

    (standalonejob)
        CLASS_TO_RUN=org.apache.flink.container.entrypoint.StandaloneApplicationClusterEntryPoint
    ;;

    (kubernetes-session)
        CLASS_TO_RUN=org.apache.flink.kubernetes.entrypoint.KubernetesSessionClusterEntrypoint
    ;;

    (kubernetes-application)
        CLASS_TO_RUN=org.apache.flink.kubernetes.entrypoint.KubernetesApplicationClusterEntrypoint
    ;;

    (kubernetes-taskmanager)
        CLASS_TO_RUN=org.apache.flink.kubernetes.taskmanager.KubernetesTaskExecutorRunner
    ;;

    (sql-gateway)
        CLASS_TO_RUN=org.apache.flink.table.gateway.SqlGateway
        SQL_GATEWAY_CLASSPATH="`findSqlGatewayJar`":"`findFlinkPythonJar`"
    ;;

    (*)
        echo "Unknown service '${SERVICE}'. $USAGE."
        exit 1
    ;;
esac

FLINK_TM_CLASSPATH=`constructFlinkClassPath`

if [ "$FLINK_IDENT_STRING" = "" ]; then
    FLINK_IDENT_STRING="$USER"
fi

pid=$FLINK_PID_DIR/flink-$FLINK_IDENT_STRING-$SERVICE.pid
mkdir -p "$FLINK_PID_DIR"
# The lock needs to be released after use because this script is started foreground
command -v flock >/dev/null 2>&1
flock_exist=$?
if [[ ${flock_exist} -eq 0 ]]; then
    exec 200<"$FLINK_PID_DIR"
    flock 200
fi
# Remove the pid file when all the processes are dead
if [ -f "$pid" ]; then
    all_dead=0
    while read each_pid; do
        # Check whether the process is still running
        kill -0 $each_pid > /dev/null 2>&1
        [[ $? -eq 0 ]] && all_dead=1
    done < "$pid"
    [ ${all_dead} -eq 0 ] && rm $pid
fi
id=$([ -f "$pid" ] && echo $(wc -l < "$pid") || echo "0")

FLINK_LOG_DIR=$(eval "echo $FLINK_LOG_DIR")
echo "FLINK_LOG_DIR: $FLINK_LOG_DIR"
if [ ! -d "$FLINK_LOG_DIR" ]; then
    mkdir -p "${FLINK_LOG_DIR}"
fi


FLINK_LOG_PREFIX="${FLINK_LOG_DIR}/${CLUSTER_COMPONENT}"
log="${FLINK_LOG_PREFIX}.log"
out="${FLINK_LOG_PREFIX}.out"
err="${FLINK_LOG_PREFIX}.err"

log_setting=(-Dlog.file="$log" -Dlog4j.configuration=file:"$FLINK_CONF_DIR"/log4j.properties -Dlog4j.configurationFile=file:"$FLINK_CONF_DIR"/log4j.properties -Dlogback.configurationFile=file:"$FLINK_CONF_DIR"/logback.xml)

# Add the current process id to pid file
echo $$ >> "$pid" 2>/dev/null

# Add env LOCAL_DIRS and PWD
if [ -n "$APP_DIR" ]; then
    if [ ! -d "$LOCAL_DIRS" ]; then
        mkdir -p "$LOCAL_DIRS"
    fi
    POD_DIR="$APP_DIR/$_FLINK_POD_NAME"
    echo "POD_DIR: $POD_DIR"
    mkdir "$POD_DIR"
    cd "$POD_DIR"

    if [[ "$PWD" != "$POD_DIR" ]]; then
        echo "Enter pod directory $POD_DIR failed"
        exit
    fi

    export LOCAL_DIRS
    echo "LOCAL_DIRS: $LOCAL_DIRS"
fi

# Release the lock because the java process runs in the foreground and would block other processes from modifying the pid file
[[ ${flock_exist} -eq 0 ]] &&  flock -u 200

# Evaluate user options for local variable expansion
FLINK_ENV_JAVA_OPTS=$(eval echo ${FLINK_ENV_JAVA_OPTS})

if [ "${STD_REDIRECT_TO_FILE}" == "true" ]; then
  # disable console appender to avoid redundant logs in out file
  log_setting=("-Dconsole.log.level=OFF" "${log_setting[@]}")
  exec 1>"${out}"
  exec 2>"${err}"
fi

# init kws env
initKwsEnv

echo "Starting $SERVICE as a console application on host $HOSTNAME."
echo "FLINK_ENV_JAVA_OPTS: $FLINK_ENV_JAVA_OPTS"
echo "classpath: `manglePathList "$FLINK_TM_CLASSPATH:$SQL_GATEWAY_CLASSPATH:$INTERNAL_HADOOP_CLASSPATHS"`"
echo "start command: " "$JAVA_RUN" $JVM_ARGS ${FLINK_ENV_JAVA_OPTS} "${log_setting[@]}" -classpath "`manglePathList "$FLINK_TM_CLASSPATH:$SQL_GATEWAY_CLASSPATH:$INTERNAL_HADOOP_CLASSPATHS"`" ${CLASS_TO_RUN} "${ARGS[@]}"

if [[ $PROCESS_MODE = "DEBUG" ]]; then
    echo "DEBUG mode"
    index_to_filter=0
    if [[ $1 = "bash" && $2 = "-c" ]]; then
        index_to_filter=3
    fi

    eval "$JAVA_RUN" $JVM_ARGS ${FLINK_ENV_JAVA_OPTS} "${log_setting[@]}" -classpath "$(manglePathList "$FLINK_TM_CLASSPATH:$SQL_GATEWAY_CLASSPATH:$INTERNAL_HADOOP_CLASSPATHS")" ${CLASS_TO_RUN} "${ARGS[@]:$index_to_filter}" &

    while true; do
        sleep 36000
    done
else
    exec "$JAVA_RUN" $JVM_ARGS ${FLINK_ENV_JAVA_OPTS} "${log_setting[@]}" -classpath "$(manglePathList "$FLINK_TM_CLASSPATH:$SQL_GATEWAY_CLASSPATH:$INTERNAL_HADOOP_CLASSPATHS")" ${CLASS_TO_RUN} "${ARGS[@]}"
fi
