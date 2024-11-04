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

package org.apache.flink.kubernetes.kubeclient.united;

import org.apache.flink.kubernetes.kubeclient.FlinkJobManagerSpecification;

import io.fabric8.kubernetes.api.model.HasMetadata;
import vo.io.kwai.batch.v1alpha1.UnitedJob;

import java.util.List;

/**
 * Composition of the created Kubernetes unitedJob components that represents a Flink application.
 */
public class KubernetesUnitedJobSpecification extends FlinkJobManagerSpecification<UnitedJob> {
    public KubernetesUnitedJobSpecification(
            UnitedJob jobManager, List<HasMetadata> accompanyingResources) {
        super(jobManager, accompanyingResources);
    }
}
