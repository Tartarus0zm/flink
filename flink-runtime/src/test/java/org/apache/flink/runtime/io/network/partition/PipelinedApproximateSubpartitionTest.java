package org.apache.flink.runtime.io.network.partition;

import org.apache.flink.core.io.IOReadableWritable;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.runtime.io.disk.NoOpFileChannelManager;
import org.apache.flink.runtime.io.network.NettyShuffleEnvironment;
import org.apache.flink.runtime.io.network.NettyShuffleEnvironmentBuilder;
import org.apache.flink.runtime.io.network.api.writer.ChannelSelector;
import org.apache.flink.runtime.io.network.api.writer.ChannelSelectorRecordWriter;
import org.apache.flink.runtime.io.network.api.writer.RecordWriter;
import org.apache.flink.runtime.io.network.api.writer.RecordWriterBuilder;
import org.apache.flink.runtime.io.network.buffer.Buffer;
import org.apache.flink.runtime.io.network.buffer.BufferBuilder;
import org.apache.flink.runtime.io.network.buffer.BufferBuilderAndConsumerTest;
import org.apache.flink.runtime.io.network.buffer.BufferConsumer;
import org.apache.flink.runtime.io.network.buffer.BufferConsumerWithPartialRecordLength;
import org.apache.flink.runtime.io.network.buffer.FreeingBufferRecycler;
import org.apache.flink.testutils.serialization.types.ByteArrayType;
import org.apache.flink.testutils.serialization.types.IntType;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Ignore;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;

import static org.apache.flink.runtime.io.network.partition.PartitionTestUtils.createPartition;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class PipelinedApproximateSubpartitionTest extends PipelinedSubpartitionTest{
	@Test
	public void testRecreateViewSuccess() throws IOException {
		PipelinedApproximateSubpartition subpartition = getSubpartition();

		PipelinedSubpartitionView view0 = subpartition.createReadView(() -> {});
		assertFalse(subpartition.isCleanupPartialRecord());

		PipelinedSubpartitionView view1 = subpartition.createReadView(() -> {});
		assertTrue(subpartition.isCleanupPartialRecord());
		assertNotEquals(view0, view1);
	}

	@Ignore("Fix and add test later.")
	@Test
	public void testCleanupPartialRecordSuccess() throws IOException, InterruptedException {
		final ResultPartition parent = createResultPartition();
		RecordWriter<ByteArrayType> recordWriter = new RecordWriterBuilder<ByteArrayType>()
			.setChannelSelector(new MySelector<>())
			.build(parent);

		PipelinedApproximateSubpartition subpartition = (PipelinedApproximateSubpartition) parent.getAllPartitions()[0];

		String data = "abcde";
		recordWriter.emit(new ByteArrayType(data.getBytes()));

		Buffer buffer = subpartition.pollBuffer().buffer();
		BufferBuilderAndConsumerTest.assertContent(buffer, 0);
	}

	PipelinedApproximateSubpartition getSubpartition() throws IOException {
		final ResultPartition parent = createResultPartition();

		return new PipelinedApproximateSubpartition(0, parent);
	}

	private BufferBuilder createBufferBuilder() {
		return new BufferBuilder(
			MemorySegmentFactory.allocateUnpooledSegment(4),
			FreeingBufferRecycler.INSTANCE);
	}

	private static ResultPartition createResultPartition() throws IOException {
		NettyShuffleEnvironment network =
			new NettyShuffleEnvironmentBuilder()
				.setNumNetworkBuffers(10)
				.setNetworkBufferSize(4 * Integer.BYTES)
				.build();

		ResultPartition resultPartition =
			createPartition(
				network,
				NoOpFileChannelManager.INSTANCE,
				ResultPartitionType.PIPELINED_APPROXIMATE,
				2);

		resultPartition.setup();
		return resultPartition;
	}

	private static final class MySelector<T extends IOReadableWritable> implements ChannelSelector<T> {
		@Override
		public void setup(int numberOfChannels) {

		}

		@Override
		public int selectChannel(T record) {
			return 0;
		}

		@Override
		public boolean isBroadcast() {
			return false;
		}
	}
}
