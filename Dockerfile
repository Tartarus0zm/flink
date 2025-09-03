###############################################################################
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
#  distributed under the :License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
###############################################################################

FROM registry-internal.corp.kuaishou.com/dataarch_k8s/flink-kbox1.17-2.5.2-client-v63-datalake:flink-v0.12

# Prepare environment
ENV FLINK_INSTALL_PATH=/opt
ENV FLINK_HOME=$FLINK_INSTALL_PATH/flink
ENV HADOOP_HOME=$FLINK_INSTALL_PATH/hadoop
ENV PATH=$FLINK_HOME/bin:$HADOOP_HOME/bin:$PATH
ENV HADOOP_COMMON_HOME=/software/clients/hadoop
ENV LD_LIBRARY_PATH=$HADOOP_COMMON_HOME/lib/native
ENV MALLOC_ARENA_MAX=4
ARG K8S_JDK_11=/home/var/lib/kbox/latest-flink-1.11
ARG YARN_JDK_11=/home/var/lib/kbox/latest

# Install Flink
ADD flink-dist/target/flink-*-SNAPSHOT-bin/flink-* $FLINK_HOME

# Install Hadoop
RUN set -ex; \
    ln -s $HADOOP_COMMON_HOME $HADOOP_HOME; \
    ln -s $K8S_JDK_11 $YARN_JDK_11;

# Configure container
COPY docker-entrypoint.sh /
ENTRYPOINT ["/docker-entrypoint.sh"]
EXPOSE 6123 8081
CMD ["help"]
