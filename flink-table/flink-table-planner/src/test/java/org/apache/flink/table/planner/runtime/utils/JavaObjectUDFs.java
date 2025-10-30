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

package org.apache.flink.table.planner.runtime.utils;

import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.functions.TableFunction;

import java.util.HashMap;
import java.util.Map;

/** Test udf with Object. */
public class JavaObjectUDFs {

    /** Object input. */
    public static class InputObject extends ScalarFunction {
        public long eval(Object o) {
            return Integer.parseInt(o.toString());
        }
    }

    /** Object output. */
    public static class OutputObject extends ScalarFunction {
        public Object eval(String s) {
            return s == null ? s : Integer.parseInt(s);
        }
    }

    /** Object input. */
    public static class InputMapObject extends ScalarFunction {
        public int eval(Map<String, Object> map, String key) {
            return (int) map.get(key);
        }
    }

    /** Object output. */
    public static class StringToObjectMap extends ScalarFunction {
        public Map<String, Object> eval(String k1, Object v1) {
            Map<String, Object> map = new HashMap<>();
            map.put(k1, v1);
            return map;
        }
    }

    /** Var input. */
    public static class VarObject extends ScalarFunction {
        public long eval(Object... os) {
            return os.length;
        }
    }

    /** Append Var input. */
    public static class AppendVarObject extends ScalarFunction {
        public long eval(String s, Object... os) {
            return s.length() + os.length + 1;
        }
    }

    /** Object input. */
    public static class InputObjectUDTF extends TableFunction<Integer> {
        public void eval(Object o) {
            collect(Integer.parseInt(o.toString()));
        }
    }

    /** Var input. */
    public static class VarObjectUDTF extends TableFunction<Integer> {
        public void eval(Object... os) {
            collect(os.length);
        }
    }

    /** Append Var input. */
    public static class AppendVarObjectUDTF extends TableFunction<Integer> {
        public void eval(String s, Object... os) {
            collect(s.length() + os.length + 1);
        }
    }
}
