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
flink_version=`grep "1.18U" pom.xml |sed 's/<version>//g' |sed 's/<\/version>//g' | sed 's/\t//g' | sed 's/-SNAPSHOT//g'`
echo "Flink version = ${flink_version}"

cd flink-dist/target/flink-*-BETA-SNAPSHOT-bin

dir_name=`ls`

echo "dir name = ${dir_name}"

mv "${dir_name}" "flink-${flink_version}"

echo "rename flink-${flink_version} success!"

tar -zcf flink-${flink_version}.tar.gz flink-${flink_version}

echo "create tar.gz file success"

curl -T flink-${flink_version}.tar.gz http://bs3-hb1.internal/image-flink-ci-upload/flink-${flink_version}.tar.gz

echo "upload blobstore success"

mv flink-${flink_version} ../flink-1.18-k8s

echo "mv dir to flink-1.18-k8s for k8s image"
