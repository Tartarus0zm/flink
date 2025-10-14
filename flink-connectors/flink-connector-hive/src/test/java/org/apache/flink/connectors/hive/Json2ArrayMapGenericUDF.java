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

package org.apache.flink.connectors.hive;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.type.CollectionType;
import org.apache.hadoop.hive.ql.exec.Description;
import org.apache.hadoop.hive.ql.exec.UDFArgumentException;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDF;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorConverters;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;

import java.util.ArrayList;
import java.util.HashMap;

import static org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorUtils.PrimitiveGrouping.STRING_GROUP;
import static org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorUtils.PrimitiveGrouping.VOID_GROUP;

/** A Hive generic udf for parse json array to array map. */
@Description(
        name = "Json2ArrayMapGenericUDF",
        value =
                "_FUNC_(json_string) - Returns ARRAY<MAP<String,String>> without special value key, return \"[]\" "
                        + "string if json_string is not a jsonarray.")
public class Json2ArrayMapGenericUDF extends GenericUDF {
    public static final String NAME = "flink_hive_json_to_arr_map_generic";
    private static final ObjectMapper myObjectMapper = new ObjectMapper();
    private static final CollectionType listType =
            myObjectMapper
                    .getTypeFactory()
                    .constructCollectionType(
                            ArrayList.class,
                            myObjectMapper
                                    .getTypeFactory()
                                    .constructMapType(HashMap.class, String.class, String.class));
    private static final ArrayList<HashMap<String, String>> defaultReturn = new ArrayList<>();
    private static final int PARAM_LENGTH = 1;
    private final transient ObjectInspectorConverters.Converter[] converters =
            new ObjectInspectorConverters.Converter[PARAM_LENGTH];
    private final transient PrimitiveObjectInspector.PrimitiveCategory[] inputTypes =
            new PrimitiveObjectInspector.PrimitiveCategory[PARAM_LENGTH];

    @Override
    public ObjectInspector initialize(ObjectInspector[] arguments) throws UDFArgumentException {
        if (arguments.length != PARAM_LENGTH) {
            throw new UDFArgumentException(
                    String.format(
                            "Json2ArrayMapGenericUDFUDF must contain %d arguments", PARAM_LENGTH));
        }
        checkArgGroups(arguments, 0, inputTypes, STRING_GROUP, VOID_GROUP);
        obtainStringConverter(arguments, 0, inputTypes, converters);

        // return ARRAY<MAP<String,String>> 类型
        return ObjectInspectorFactory.getStandardListObjectInspector(
                ObjectInspectorFactory.getStandardMapObjectInspector(
                        PrimitiveObjectInspectorFactory.javaStringObjectInspector,
                        PrimitiveObjectInspectorFactory.javaStringObjectInspector));
    }

    @Override
    public Object evaluate(DeferredObject[] args) throws HiveException, IllegalArgumentException {
        String jsonString = getStringValue(args, 0, converters);
        if (jsonString == null) {
            return defaultReturn;
        }
        if (jsonString.isEmpty()) {
            return defaultReturn;
        }

        try {
            return myObjectMapper.readValue(jsonString, listType);
        } catch (Exception e) {
            e.printStackTrace();
            return defaultReturn;
        }
    }

    @Override
    public String getDisplayString(String[] args) {
        return "Json2ArrayMapGenericUDF(" + args[0] + ")";
    }
}
