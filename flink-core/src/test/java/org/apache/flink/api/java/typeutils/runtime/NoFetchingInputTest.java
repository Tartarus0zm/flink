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

package org.apache.flink.api.java.typeutils.runtime;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Output;

import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;

import org.junit.Test;

import java.io.IOException;

import static org.junit.Assert.assertNotNull;

/**
 * Tests for {@link NoFetchingInput}, specifically for deserializing objects
 * whose serialized form is an empty byte array (zero bytes).
 *
 * <p>Regression test for FLINK-31708 / FLINK-34954 / FLINK-35215.
 */
public class NoFetchingInputTest {

	/**
	 * Tests that deserializing an object whose Kryo serialization produces zero bytes
	 * does not throw an exception. This is the case for protobuf messages with all
	 * default field values, which serialize to an empty byte array.
	 */
	@Test
	public void testDeserializeEmptyObject() throws IOException {
		Kryo kryo = new Kryo();
		kryo.register(Object.class, new EmptyObjectSerializer());

		// Serialize the object via KryoSerializer's pattern: DataOutputView -> DataOutputViewStream -> Output
		DataOutputSerializer outputSerializer = new DataOutputSerializer(64);
		DataOutputViewStream outputViewStream = new DataOutputViewStream(outputSerializer);
		Output output = new Output(outputViewStream);

		kryo.writeClassAndObject(output, new Object());
		output.flush();

		byte[] serialized = outputSerializer.getCopyOfBuffer();

		// Deserialize via the same pattern: DataInputView -> DataInputViewStream -> NoFetchingInput
		DataInputDeserializer inputDeserializer = new DataInputDeserializer(serialized, 0, serialized.length);
		DataInputViewStream inputViewStream = new DataInputViewStream(inputDeserializer);
		NoFetchingInput input = new NoFetchingInput(inputViewStream);

		Object result = kryo.readClassAndObject(input);
		assertNotNull(result);
	}

	/**
	 * A Kryo Serializer that writes zero bytes during serialization and reads zero bytes
	 * during deserialization, simulating the behavior of protobuf's ProtobufSerializer
	 * when serializing a message with all default values.
	 */
	private static class EmptyObjectSerializer extends Serializer<Object> {

		@Override
		public void write(Kryo kryo, Output output, Object object) {
			// Write zero bytes - simulates protobuf empty message serialization
			output.writeBytes(new byte[0]);
		}

		@Override
		public Object read(Kryo kryo, com.esotericsoftware.kryo.io.Input input, Class<Object> type) {
			// Read zero bytes - simulates protobuf empty message deserialization
			input.readBytes(0);
			return new Object();
		}
	}
}
