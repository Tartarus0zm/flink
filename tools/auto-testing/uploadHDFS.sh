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
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
###############################################################################


HADOOP_USER_NAME=hdp
ALL_HDFS_URLS=("http://flink-webhdfs-hudi.internal:14000/webhdfs/v1")
HDFS_PATH_FILE=/home/hdp/flink/1.10/benchmark/lib

cd ../../flink-dist/target/flink-*-SNAPSHOT-bin/flink-1.10.0T-SNAPSHOT/lib

for file_name in $( ls ) ; do
  for WEB_HDFS_URL in ${ALL_HDFS_URLS[*]} ; do
    echo "Deleting ${file_name} from ${WEB_HDFS_URL}..."
    curl -i -X DELETE -H 'Content-Type:application/octet-stream' \
    "${WEB_HDFS_URL}${HDFS_PATH_FILE}/${file_name}?op=DELETE&user.name=${HADOOP_USER_NAME}&recursive=false"
    echo "Deleting ${file_name} succeeded"
  done
done

for file_name in $( ls ) ; do
  for WEB_HDFS_URL in ${ALL_HDFS_URLS[*]} ; do
    echo "Uploading ${file_name} to ${WEB_HDFS_URL}..."
    curl -i -X PUT -H 'Content-Type:application/octet-stream' \
      -T ${file_name} \
      "${WEB_HDFS_URL}${HDFS_PATH_FILE}/${file_name}?replication=3&op=CREATE&data=true&user.name=${HADOOP_USER_NAME}&overwrite=true"
    echo "Uploading ${file_name} succeeded"
  done
done

