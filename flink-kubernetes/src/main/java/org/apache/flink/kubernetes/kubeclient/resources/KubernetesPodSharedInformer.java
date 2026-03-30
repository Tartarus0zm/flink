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

package org.apache.flink.kubernetes.kubeclient.resources;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.kubernetes.kubeclient.FlinkKubeClient.WatchCallbackHandler;

import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.NamespacedKubernetesClient;
import io.fabric8.kubernetes.client.informers.ResourceEventHandler;
import io.fabric8.kubernetes.client.informers.SharedIndexInformer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;

/**
 * Pod watcher backed by {@link SharedIndexInformer}. Compared to the raw Watch API, the informer
 * provides automatic reconnection (including HTTP 410 GONE and network interruptions), list-watch
 * synchronization, local indexer cache, and built-in exponential backoff retry.
 */
public class KubernetesPodSharedInformer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(KubernetesPodSharedInformer.class);

    private final SharedIndexInformer<Pod> informer;

    public KubernetesPodSharedInformer(
            NamespacedKubernetesClient client,
            Map<String, String> labels,
            WatchCallbackHandler<KubernetesPod> handler) {

        this.informer =
                client.pods().withLabels(labels).inform(new PodResourceEventHandler(handler), 0);

        LOG.info("Started Pod SharedIndexInformer with labels: {}", labels);
    }

    @VisibleForTesting
    protected KubernetesPodSharedInformer() {
        this.informer = null;
    }

    public SharedIndexInformer<Pod> getInformer() {
        return informer;
    }

    @Override
    public void close() {
        LOG.info("Stopping Pod SharedIndexInformer.");
        if (informer != null) {
            informer.stop();
        }
    }

    private static class PodResourceEventHandler implements ResourceEventHandler<Pod> {

        private final WatchCallbackHandler<KubernetesPod> handler;

        PodResourceEventHandler(WatchCallbackHandler<KubernetesPod> handler) {
            this.handler = handler;
        }

        @Override
        public void onAdd(Pod pod) {
            LOG.debug("Pod ADDED: {}", pod.getMetadata().getName());
            handler.onAdded(Collections.singletonList(new KubernetesPod(pod)));
        }

        @Override
        public void onUpdate(Pod oldPod, Pod newPod) {
            LOG.debug("Pod MODIFIED: {}", newPod.getMetadata().getName());
            handler.onModified(Collections.singletonList(new KubernetesPod(newPod)));
        }

        @Override
        public void onDelete(Pod pod, boolean deletedFinalStateUnknown) {
            LOG.debug(
                    "Pod DELETED: {}, deletedFinalStateUnknown: {}",
                    pod.getMetadata().getName(),
                    deletedFinalStateUnknown);
            handler.onDeleted(Collections.singletonList(new KubernetesPod(pod)));
        }
    }
}
