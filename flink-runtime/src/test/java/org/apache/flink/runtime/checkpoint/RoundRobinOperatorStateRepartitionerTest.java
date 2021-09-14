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

package org.apache.flink.runtime.checkpoint;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.runtime.state.OperatorStreamStateHandle;
import org.apache.flink.runtime.state.StreamStateHandle;
import org.apache.flink.runtime.state.filesystem.FileStateHandle;
import org.junit.Assert;
import org.junit.Test;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
public class RoundRobinOperatorStateRepartitionerTest {
	@Test
	public void testRepartitionUnionMergedState() {
		RoundRobinOperatorStateRepartitioner instance =
				(RoundRobinOperatorStateRepartitioner)
						RoundRobinOperatorStateRepartitioner.INSTANCE;
		OperatorStateHandle mergedOperatorStateHandle =
				new OperatorStreamStateHandle(
						new HashMap<String, OperatorStateHandle.StateMetaInfo>() {
							{
								put(
										"state1",
										new OperatorStateHandle.StateMetaInfo(
												new long[] {1L, 2L},
												OperatorStateHandle.Mode.UNION));
								put(
										"state2",
										new OperatorStateHandle.StateMetaInfo(
												new long[] {3L, 4L},
												OperatorStateHandle.Mode.UNION));
							}
						},
						new FileStateHandle(new Path("/merge"), 1));
		OperatorStateHandle operatorStateHandle1 =
				new OperatorStreamStateHandle(
						new HashMap<String, OperatorStateHandle.StateMetaInfo>() {
							{
								put(
										"state1",
										new OperatorStateHandle.StateMetaInfo(
												new long[] {1L}, OperatorStateHandle.Mode.UNION));
								put(
										"state2",
										new OperatorStateHandle.StateMetaInfo(
												new long[] {2L}, OperatorStateHandle.Mode.UNION));
								put(
										"state3",
										new OperatorStateHandle.StateMetaInfo(
												new long[] {3L},
												OperatorStateHandle.Mode.SPLIT_DISTRIBUTE));
							}
						},
						new FileStateHandle(new Path("/path1"), 1));
		OperatorStateHandle operatorStateHandle2 =
				new OperatorStreamStateHandle(
						new HashMap<String, OperatorStateHandle.StateMetaInfo>() {
							{
								put(
										"state1",
										new OperatorStateHandle.StateMetaInfo(
												new long[] {1L}, OperatorStateHandle.Mode.UNION));
								put(
										"state2",
										new OperatorStateHandle.StateMetaInfo(
												new long[] {2L}, OperatorStateHandle.Mode.UNION));
								put(
										"state3",
										new OperatorStateHandle.StateMetaInfo(
												new long[] {3L},
												OperatorStateHandle.Mode.SPLIT_DISTRIBUTE));
							}
						},
						new FileStateHandle(new Path("/path2"), 1));
		List<Map<StreamStateHandle, OperatorStateHandle>> mergeMapList = new ArrayList<>();
		mergeMapList.add(
				new HashMap<StreamStateHandle, OperatorStateHandle>() {
					{
						put(operatorStateHandle1.getDelegateStateHandle(), operatorStateHandle1);
					}
				});
		mergeMapList.add(
				new HashMap<StreamStateHandle, OperatorStateHandle>() {
					{
						put(operatorStateHandle2.getDelegateStateHandle(), operatorStateHandle2);
					}
				});
		List<Map<StreamStateHandle, OperatorStateHandle>> expectedResult = new ArrayList<>();
		expectedResult.add(
				new HashMap<StreamStateHandle, OperatorStateHandle>() {
					{
						OperatorStateHandle tmp =
								new OperatorStreamStateHandle(
										new HashMap<String, OperatorStateHandle.StateMetaInfo>() {
											{
												put(
														"state3",
														new OperatorStateHandle.StateMetaInfo(
																new long[] {3L},
																OperatorStateHandle.Mode
																		.SPLIT_DISTRIBUTE));
											}
										},
										new FileStateHandle(new Path("/path1"), 1));
						put(tmp.getDelegateStateHandle(), tmp);
						put(
								mergedOperatorStateHandle.getDelegateStateHandle(),
								mergedOperatorStateHandle);
					}
				});
		expectedResult.add(
				new HashMap<StreamStateHandle, OperatorStateHandle>() {
					{
						OperatorStateHandle tmp =
								new OperatorStreamStateHandle(
										new HashMap<String, OperatorStateHandle.StateMetaInfo>() {
											{
												put(
														"state3",
														new OperatorStateHandle.StateMetaInfo(
																new long[] {3L},
																OperatorStateHandle.Mode
																		.SPLIT_DISTRIBUTE));
											}
										},
										new FileStateHandle(new Path("/path2"), 1));
						put(tmp.getDelegateStateHandle(), tmp);
						put(
								mergedOperatorStateHandle.getDelegateStateHandle(),
								mergedOperatorStateHandle);
					}
				});
		List<Map<StreamStateHandle, OperatorStateHandle>> result =
				instance.repartitionUnionMergedState(mergedOperatorStateHandle, mergeMapList);
		Assert.assertEquals(3, operatorStateHandle1.getStateNameToPartitionOffsets().size());
		Assert.assertEquals(3, operatorStateHandle2.getStateNameToPartitionOffsets().size());
		Assert.assertEquals(expectedResult, result);
	}
}