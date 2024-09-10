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

package org.apache.flink.runtime.jobmaster;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.ConfigConstants;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.rest.handler.hotupdate.HotUpdateType;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.test.util.MiniClusterWithClientResource;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.apache.flink.test.util.TestUtils.tryExecuteAsync;
import static org.apache.flink.test.util.TestUtils.waitUntilAllTasksAreRunning;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Integration tests related to config hot updating. */
public class HotUpdateConfigITCase {
    private static final String CONFIG_KEY = ConfigConstants.DEFAULT_DYNAMIC_CONF_PREFIX + ".key";
    private static final String CONFIG_VALUE = "abc";
    private static CountDownLatch latch;
    private static CountDownLatch checkpointBeforeLatch;
    private static CountDownLatch checkpointAfterLatch;

    @Rule
    public MiniClusterWithClientResource cluster =
            new MiniClusterWithClientResource(
                    new MiniClusterResourceConfiguration.Builder()
                            .setConfiguration(new Configuration())
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(2)
                            .build());

    @Rule public final Timeout timeout = Timeout.millis(300000L);

    /** Test hot update user config. */
    @Test
    public void testHotUpdateUserConfig() throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        latch = new CountDownLatch(2);
        env.setParallelism(1)
                .setBufferTimeout(0)
                .setMaxParallelism(128)
                .disableOperatorChaining()
                .setRestartStrategy(RestartStrategies.noRestart());
        env.addSource(new SimpleSource()).map(new BlockingMapper<>()).addSink(new NoOpSink());

        final JobClient jobClient = tryExecuteAsync(env, "testThreeTasks");

        waitUntilAllTasksAreRunning(cluster.getRestClusterClient(), jobClient.getJobID());

        cluster.getMiniCluster()
                .getDispatcherGatewayFuture()
                .get()
                .hotUpdateConfig(
                        jobClient.getJobID().toHexString(),
                        CONFIG_KEY,
                        CONFIG_VALUE,
                        Time.seconds(5));

        assertTrue(latch.await(300, TimeUnit.SECONDS));
        jobClient.cancel().get();
    }

    /** Test source control command. */
    @Test
    public void testSourceControl() throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        latch = new CountDownLatch(1);
        env.setParallelism(1)
                .setBufferTimeout(0)
                .setMaxParallelism(128)
                .disableOperatorChaining()
                .setRestartStrategy(RestartStrategies.noRestart());
        env.addSource(new SimpleSource()).map(new BlockingMapper<>()).addSink(new NoOpSink());
        SimpleSource.commands.clear();

        final JobClient jobClient = tryExecuteAsync(env, "testThreeTasks");

        waitUntilAllTasksAreRunning(cluster.getRestClusterClient(), jobClient.getJobID());

        cluster.getMiniCluster()
                .getDispatcherGatewayFuture()
                .get()
                .hotUpdateConfig(
                        jobClient.getJobID().toHexString(),
                        HotUpdateType.SEEK_TO_END.getName(),
                        "true",
                        Time.seconds(5));

        assertTrue(latch.await(300, TimeUnit.SECONDS));
        assertEquals(SimpleSource.commands.get(HotUpdateType.SEEK_TO_END.getName()), "true");
        jobClient.cancel().get();
    }

    /** Test source control command. */
    @Test
    public void testCheckpointControl() throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        latch = new CountDownLatch(1);
        checkpointBeforeLatch = new CountDownLatch(1);
        checkpointAfterLatch = new CountDownLatch(1);
        env.setParallelism(1)
                .setBufferTimeout(0)
                .setMaxParallelism(128)
                .disableOperatorChaining()
                .setRestartStrategy(RestartStrategies.noRestart());
        env.getCheckpointConfig().setCheckpointInterval(100);
        env.addSource(new SimpleSource()).map(new BlockingMapper<>()).addSink(new NoOpSink());
        SimpleSource.commands.clear();

        final JobClient jobClient = tryExecuteAsync(env, "testThreeTasks");

        waitUntilAllTasksAreRunning(cluster.getRestClusterClient(), jobClient.getJobID());

        assertTrue(checkpointBeforeLatch.await(300, TimeUnit.SECONDS));

        cluster.getMiniCluster()
                .getDispatcherGatewayFuture()
                .get()
                .hotUpdateConfig(
                        jobClient.getJobID().toHexString(),
                        HotUpdateType.ENABLE_CHECKPOINT.getName(),
                        "false",
                        Time.seconds(5));

        assertTrue(latch.await(300, TimeUnit.SECONDS));
        assertEquals(SimpleSource.commands.get(HotUpdateType.ENABLE_CHECKPOINT.getName()), "false");

        assertFalse(checkpointAfterLatch.await(30, TimeUnit.SECONDS));
        jobClient.cancel().get();
    }

    /** Fails once the first map instance reaches failCount. */
    private static class BlockingMapper<T> extends RichMapFunction<T, T> {
        private static final long serialVersionUID = 1L;
        private boolean hasCount = false;

        @Override
        public T map(T value) throws Exception {
            if (!hasCount) {
                Optional.ofNullable(
                                getRuntimeContext().getExecutionConfig().getDynamicConf(CONFIG_KEY))
                        .ifPresent(
                                v -> {
                                    if (v.equals(CONFIG_VALUE)) {
                                        latch.countDown();
                                        hasCount = true;
                                    }
                                });
            }

            return value;
        }
    }

    /** Simple source. */
    private static class SimpleSource extends RichParallelSourceFunction<Integer>
            implements CheckpointedFunction {
        private static final long serialVersionUID = 1L;
        private static final Map<String, String> commands = new ConcurrentHashMap<>();
        private volatile boolean running = true;
        private boolean hasCount = false;
        private volatile boolean checkpointEnabled = true;

        @Override
        public void run(SourceContext<Integer> ctx) throws Exception {
            while (running) {
                if (!hasCount) {
                    if ("true".equals(commands.get(HotUpdateType.SEEK_TO_END.getName()))) {
                        latch.countDown();
                        hasCount = true;
                    }
                }
                if (!hasCount) {
                    if ("false".equals(commands.get(HotUpdateType.ENABLE_CHECKPOINT.getName()))) {
                        checkpointEnabled = false;
                        latch.countDown();
                    }
                }
                Thread.sleep(10);
                ctx.collect(1);
            }
        }

        @Override
        public void cancel() {
            running = false;
        }

        @Override
        public void triggerSourceControl(String key, String value) {
            commands.put(key, value);
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            if (checkpointEnabled) {
                checkpointBeforeLatch.countDown();
            } else {
                checkpointAfterLatch.countDown();
            }
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {}
    }

    /** No op sink. */
    private static class NoOpSink extends RichSinkFunction<Integer> {
        private static final long serialVersionUID = 1L;
        private boolean hasCount = false;

        @Override
        public void invoke(Integer tuple, Context ctx) throws Exception {
            if (!hasCount) {
                Optional.ofNullable(
                                getRuntimeContext().getExecutionConfig().getDynamicConf(CONFIG_KEY))
                        .ifPresent(
                                v -> {
                                    if (v.equals(CONFIG_VALUE)) {
                                        latch.countDown();
                                        hasCount = true;
                                    }
                                });
            }
        }
    }
}
