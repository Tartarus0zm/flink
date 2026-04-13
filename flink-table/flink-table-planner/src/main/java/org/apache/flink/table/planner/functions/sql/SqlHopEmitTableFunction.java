/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.planner.functions.sql;

/**
 * SqlHopEmitTableFunction implements the HOP_EMIT window table function.
 *
 * <p>HOP_EMIT extends standard HOP with two features:
 *
 * <ul>
 *   <li>Idle key detection: emits empty message when a key has no data for one window size
 *   <li>Deduplication: skips output when aggregation result equals the previous emission
 * </ul>
 *
 * <p>Same parameters as HOP: (TABLE, DESCRIPTOR(timecol), slide, size [, offset])
 */
public class SqlHopEmitTableFunction extends SqlHopTableFunction {
    public SqlHopEmitTableFunction() {
        super("HOP_EMIT");
    }
}
