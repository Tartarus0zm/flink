#!/bin/sh
# ----------------------------------------------------------------------------
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
# ----------------------------------------------------------------------------

# ----------------------------------------------------------------------------
# Apache Maven Wrapper startup batch script, version 3.2.0
#
# Required ENV vars:
# ------------------
#   JAVA_HOME - location of a JDK home dir
#
# Optional ENV vars
# -----------------
#   MAVEN_OPTS - parameters passed to the Java VM when running Maven
#     e.g. to debug Maven itself, use
#       set MAVEN_OPTS=-Xdebug -Xrunjdwp:transport=dt_socket,server=y,suspend=y,address=8000
#   MAVEN_SKIP_RC - flag to disable loading of mavenrc files
# ----------------------------------------------------------------------------
HERE="`dirname \"$0\"`"             # relative
HERE="`( cd \"$HERE\" && pwd )`"    # absolutized and normalized
if [ -z "$HERE" ] ; then
	exit 1
fi

source "${HERE}/../travis/stage.sh"

MODULE=$1

if [ $MODULE == "compile" ]; then
    mvn clean install -Dmaven.repo.local=${KCI_ENGINE_WORKSPACE}/flink -Dcheckstyle.skip=true -Drat.skip=true -Drat.ignoreErrors=true  -DskipTests -Dskip-webui-build -pl '!flink-end-to-end-tests' -Dscala-2.11 -Djdk11 -Dflink.forkCount=4 -Dflink.forkCountTestPackage=4 -B -nsu -Dskip.npm -Drat.ignoreErrors=true -Dmaven.wagon.http.pool=false -Dorg.slf4j.simpleLogger.showDateTime=true
else
    MVN_TEST_MODULES=$(get_test_modules_for_stage ${MODULE})
    echo $MVN_TEST_MODULES
    mvn verify -Dmaven.repo.local=${KCI_ENGINE_WORKSPACE}/flink $MVN_TEST_MODULES -Dflink.tests.with-openssl -Dscala-2.11 -Djdk11 -Pskip-webui-build -Dfast -Dcheckstyle.skip=true -Drat.skip=true -Drat.ignoreErrors=true -Dflink.forkCount=2 -Dflink.forkCountTestPackage=2 -B -nsu -Dskip.npm -Dmaven.wagon.http.pool=false -Dorg.slf4j.simpleLogger.showDateTime=true -Dorg.slf4j.simpleLogger.dateTimeFormat=HH:mm:ss.SSS -Dorg.slf4j.simpleLogger.log.org.apache.maven.cli.transfer.Slf4jMavenTransferListener=warn -Dmaven.test.redirectTestOutputToFile=true
fi
