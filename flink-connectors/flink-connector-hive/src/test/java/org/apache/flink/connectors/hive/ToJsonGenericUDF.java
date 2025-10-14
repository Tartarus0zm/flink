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

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerationException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;

import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.ql.exec.Description;
import org.apache.hadoop.hive.ql.exec.UDFArgumentException;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDF;
import org.apache.hadoop.hive.serde2.objectinspector.ConstantObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ListObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.MapObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector.Category;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector.PrimitiveCategory;
import org.apache.hadoop.hive.serde2.objectinspector.StructField;
import org.apache.hadoop.hive.serde2.objectinspector.StructObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.BinaryObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.BooleanObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.ByteObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.DoubleObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.FloatObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.IntObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.LongObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.ShortObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.StringObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.TimestampObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.WritableConstantBooleanObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.WritableHiveDecimalObjectInspector;
import org.joda.time.format.DateTimeFormatter;
import org.joda.time.format.ISODateTimeFormat;

import java.io.IOException;
import java.io.StringWriter;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** A Hive generic udf for wrapping a string to json string. */
@Description(
        name = "to_json",
        value =
                "_FUNC_(struct, convert_to_camel_case) - Returns a JSON string from an arbitrary Hive structure.")
public class ToJsonGenericUDF extends GenericUDF {
    public static final String NAME = "flink_hive_to_json_generic";
    private InspectorHandle inspHandle;
    private Boolean convertFlag;
    private JsonFactory jsonFactory;
    private ObjectInspector[] args;

    public ToJsonGenericUDF() {
        this.convertFlag = Boolean.FALSE;
    }

    public static String toCamelCase(String underscore) {
        StringBuilder sb = new StringBuilder();
        String[] splArr = underscore.toLowerCase().split("_");
        sb.append(splArr[0]);

        for (int i = 1; i < splArr.length; ++i) {
            String word = splArr[i];
            char firstChar = word.charAt(0);
            if (firstChar >= 'a' && firstChar <= 'z') {
                sb.append((char) (word.charAt(0) + 65 - 97));
                sb.append(word.substring(1));
            } else {
                sb.append(word);
            }
        }

        return sb.toString();
    }

    private InspectorHandle generateInspectorHandle(ObjectInspector insp)
            throws UDFArgumentException {
        ObjectInspector.Category cat = insp.getCategory();
        if (cat == Category.MAP) {
            return new MapInspectorHandle((MapObjectInspector) insp);
        } else if (cat == Category.LIST) {
            return new ArrayInspectorHandle((ListObjectInspector) insp);
        } else if (cat == Category.STRUCT) {
            return new StructInspectorHandle((StructObjectInspector) insp);
        } else {
            if (cat == Category.PRIMITIVE) {
                PrimitiveObjectInspector primInsp = (PrimitiveObjectInspector) insp;
                PrimitiveObjectInspector.PrimitiveCategory primCat =
                        primInsp.getPrimitiveCategory();
                if (primCat == PrimitiveCategory.STRING) {
                    return new StringInspectorHandle((StringObjectInspector) primInsp);
                }

                if (primCat == PrimitiveCategory.INT) {
                    return new IntInspectorHandle((IntObjectInspector) primInsp);
                }

                if (primCat == PrimitiveCategory.LONG) {
                    return new LongInspectorHandle((LongObjectInspector) primInsp);
                }

                if (primCat == PrimitiveCategory.SHORT) {
                    return new ShortInspectorHandle((ShortObjectInspector) primInsp);
                }

                if (primCat == PrimitiveCategory.BOOLEAN) {
                    return new BooleanInspectorHandle((BooleanObjectInspector) primInsp);
                }

                if (primCat == PrimitiveCategory.FLOAT) {
                    return new FloatInspectorHandle((FloatObjectInspector) primInsp);
                }

                if (primCat == PrimitiveCategory.DOUBLE) {
                    return new DoubleInspectorHandle((DoubleObjectInspector) primInsp);
                }

                if (primCat == PrimitiveCategory.BYTE) {
                    return new ByteInspectorHandle((ByteObjectInspector) primInsp);
                }

                if (primCat == PrimitiveCategory.BINARY) {
                    return new BinaryInspectorHandle((BinaryObjectInspector) primInsp);
                }

                if (primCat == PrimitiveCategory.TIMESTAMP) {
                    return new TimestampInspectorHandle((TimestampObjectInspector) primInsp);
                }

                if (primCat == PrimitiveCategory.DECIMAL) {
                    return new DecimalInspectorHandle(
                            (WritableHiveDecimalObjectInspector) primInsp);
                }
            }

            throw new UDFArgumentException("Don't know how to handle object inspector " + insp);
        }
    }

    public Object evaluate(GenericUDF.DeferredObject[] args) throws HiveException {
        try {
            this.runtimeInitial();
            StringWriter writer = new StringWriter();
            JsonGenerator gen = this.jsonFactory.createJsonGenerator(writer);
            this.inspHandle.generateJson(gen, args[0].get());
            gen.close();
            writer.close();
            return writer.toString();
        } catch (IOException io) {
            throw new HiveException(io);
        }
    }

    public String getDisplayString(String[] args) {
        return "to_json(" + args[0] + ")";
    }

    private void runtimeInitial() throws UDFArgumentException {
        if (this.inspHandle == null) {
            synchronized (this) {
                if (this.inspHandle == null) {
                    if (this.args.length != 1 && this.args.length != 2) {
                        throw new UDFArgumentException(
                                " ToJson takes an object as an argument, and an optional to_camel_case flag");
                    } else {
                        ObjectInspector oi = this.args[0];
                        this.inspHandle = this.generateInspectorHandle(oi);
                        if (this.args.length == 2) {
                            ObjectInspector flagInsp = this.args[1];
                            if (flagInsp.getCategory() != Category.PRIMITIVE
                                    || ((PrimitiveObjectInspector) flagInsp).getPrimitiveCategory()
                                            != PrimitiveCategory.BOOLEAN
                                    || !(flagInsp instanceof ConstantObjectInspector)) {
                                throw new UDFArgumentException(
                                        " ToJson takes an object as an argument, and an optional to_camel_case flag");
                            }

                            WritableConstantBooleanObjectInspector constInsp =
                                    (WritableConstantBooleanObjectInspector) flagInsp;
                            this.convertFlag = constInsp.getWritableConstantValue().get();
                        }

                        this.jsonFactory = new JsonFactory();
                    }
                }
            }
        }
    }

    public ObjectInspector initialize(ObjectInspector[] args) throws UDFArgumentException {
        this.args = args;
        return PrimitiveObjectInspectorFactory.javaStringObjectInspector;
    }

    private interface InspectorHandle {
        void generateJson(JsonGenerator var1, Object var2)
                throws JsonGenerationException, IOException;
    }

    private class MapInspectorHandle implements InspectorHandle {
        private final MapObjectInspector mapInspector;
        private StringObjectInspector keyObjectInspector;
        private InspectorHandle valueInspector;

        public MapInspectorHandle(MapObjectInspector mInsp) throws UDFArgumentException {
            this.mapInspector = mInsp;

            try {
                this.keyObjectInspector = (StringObjectInspector) mInsp.getMapKeyObjectInspector();
            } catch (ClassCastException var4) {
                throw new UDFArgumentException(
                        "Only Maps with strings as keys can be converted to valid JSON");
            }

            this.valueInspector =
                    ToJsonGenericUDF.this.generateInspectorHandle(
                            mInsp.getMapValueObjectInspector());
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                gen.writeStartObject();
                Map<?, ?> map = this.mapInspector.getMap(obj);

                for (Map.Entry entry : map.entrySet()) {
                    String keyJson = this.keyObjectInspector.getPrimitiveJavaObject(entry.getKey());
                    if (ToJsonGenericUDF.this.convertFlag) {
                        gen.writeFieldName(toCamelCase(keyJson));
                    } else {
                        gen.writeFieldName(keyJson);
                    }

                    this.valueInspector.generateJson(gen, entry.getValue());
                }

                gen.writeEndObject();
            }
        }
    }

    private class StructInspectorHandle implements InspectorHandle {
        private StructObjectInspector structInspector;
        private List<String> fieldNames;
        private List<InspectorHandle> fieldInspectorHandles;

        public StructInspectorHandle(StructObjectInspector insp) throws UDFArgumentException {
            this.structInspector = insp;
            List<? extends StructField> fieldList = insp.getAllStructFieldRefs();
            this.fieldNames = new ArrayList();
            this.fieldInspectorHandles = new ArrayList();

            for (StructField sf : fieldList) {
                this.fieldNames.add(sf.getFieldName());
                this.fieldInspectorHandles.add(
                        ToJsonGenericUDF.this.generateInspectorHandle(
                                sf.getFieldObjectInspector()));
            }
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                gen.writeStartObject();
                List structObjs = this.structInspector.getStructFieldsDataAsList(obj);

                for (int i = 0; i < this.fieldNames.size(); ++i) {
                    String fieldName = (String) this.fieldNames.get(i);
                    if (ToJsonGenericUDF.this.convertFlag) {
                        gen.writeFieldName(toCamelCase(fieldName));
                    } else {
                        gen.writeFieldName(fieldName);
                    }

                    ((InspectorHandle) this.fieldInspectorHandles.get(i))
                            .generateJson(gen, structObjs.get(i));
                }

                gen.writeEndObject();
            }
        }
    }

    private class ArrayInspectorHandle implements InspectorHandle {
        private ListObjectInspector arrayInspector;
        private InspectorHandle valueInspector;

        public ArrayInspectorHandle(ListObjectInspector lInsp) throws UDFArgumentException {
            this.arrayInspector = lInsp;
            this.valueInspector =
                    ToJsonGenericUDF.this.generateInspectorHandle(
                            this.arrayInspector.getListElementObjectInspector());
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                gen.writeStartArray();

                for (Object listObj : this.arrayInspector.getList(obj)) {
                    this.valueInspector.generateJson(gen, listObj);
                }

                gen.writeEndArray();
            }
        }
    }

    private class StringInspectorHandle implements InspectorHandle {
        private StringObjectInspector strInspector;

        public StringInspectorHandle(StringObjectInspector insp) {
            this.strInspector = insp;
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                String str = this.strInspector.getPrimitiveJavaObject(obj);
                gen.writeString(str);
            }
        }
    }

    private class IntInspectorHandle implements InspectorHandle {
        private IntObjectInspector intInspector;

        public IntInspectorHandle(IntObjectInspector insp) {
            this.intInspector = insp;
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                int num = this.intInspector.get(obj);
                gen.writeNumber(num);
            }
        }
    }

    private class DoubleInspectorHandle implements InspectorHandle {
        private DoubleObjectInspector dblInspector;

        public DoubleInspectorHandle(DoubleObjectInspector insp) {
            this.dblInspector = insp;
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                double num = this.dblInspector.get(obj);
                gen.writeNumber(num);
            }
        }
    }

    private class DecimalInspectorHandle implements InspectorHandle {
        private WritableHiveDecimalObjectInspector decimalInspector;

        public DecimalInspectorHandle(WritableHiveDecimalObjectInspector insp) {
            this.decimalInspector = insp;
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                HiveDecimal decimal = this.decimalInspector.getPrimitiveJavaObject(obj);
                gen.writeNumber(decimal.bigDecimalValue());
            }
        }
    }

    private class LongInspectorHandle implements InspectorHandle {
        private LongObjectInspector longInspector;

        public LongInspectorHandle(LongObjectInspector insp) {
            this.longInspector = insp;
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                long num = this.longInspector.get(obj);
                gen.writeNumber(num);
            }
        }
    }

    private class ShortInspectorHandle implements InspectorHandle {
        private ShortObjectInspector shortInspector;

        public ShortInspectorHandle(ShortObjectInspector insp) {
            this.shortInspector = insp;
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                short num = this.shortInspector.get(obj);
                gen.writeNumber(num);
            }
        }
    }

    private class ByteInspectorHandle implements InspectorHandle {
        private ByteObjectInspector byteInspector;

        public ByteInspectorHandle(ByteObjectInspector insp) {
            this.byteInspector = insp;
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                byte num = this.byteInspector.get(obj);
                gen.writeNumber(num);
            }
        }
    }

    private class FloatInspectorHandle implements InspectorHandle {
        private FloatObjectInspector floatInspector;

        public FloatInspectorHandle(FloatObjectInspector insp) {
            this.floatInspector = insp;
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                float num = this.floatInspector.get(obj);
                gen.writeNumber(num);
            }
        }
    }

    private class BooleanInspectorHandle implements InspectorHandle {
        private BooleanObjectInspector boolInspector;

        public BooleanInspectorHandle(BooleanObjectInspector insp) {
            this.boolInspector = insp;
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                boolean tf = this.boolInspector.get(obj);
                gen.writeBoolean(tf);
            }
        }
    }

    private class BinaryInspectorHandle implements InspectorHandle {
        private BinaryObjectInspector binaryInspector;

        public BinaryInspectorHandle(BinaryObjectInspector insp) {
            this.binaryInspector = insp;
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                byte[] bytes = this.binaryInspector.getPrimitiveJavaObject(obj);
                gen.writeBinary(bytes);
            }
        }
    }

    private class TimestampInspectorHandle implements InspectorHandle {
        private TimestampObjectInspector timestampInspector;
        private DateTimeFormatter isoFormatter = ISODateTimeFormat.dateTimeNoMillis();

        public TimestampInspectorHandle(TimestampObjectInspector insp) {
            this.timestampInspector = insp;
        }

        public void generateJson(JsonGenerator gen, Object obj)
                throws JsonGenerationException, IOException {
            if (obj == null) {
                gen.writeNull();
            } else {
                Timestamp timestamp = this.timestampInspector.getPrimitiveJavaObject(obj);
                String timeStr = this.isoFormatter.print(timestamp.getTime());
                gen.writeString(timeStr);
            }
        }
    }
}
