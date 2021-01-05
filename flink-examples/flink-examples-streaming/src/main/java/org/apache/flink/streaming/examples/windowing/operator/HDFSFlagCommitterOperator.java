package org.apache.flink.streaming.examples.windowing.operator;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.fs.hdfs.HadoopFsFactory;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.net.URI;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Use the checkpoint success notification and that the watermark is greater than the window maximum time to trigger the creation of the hdfs flag file.
 */
public class HDFSFlagCommitterOperator <T, Void> extends AbstractStreamOperator<Void>
	implements OneInputStreamOperator<T, Void> {

	private String baseHdfsPath;
	private Configuration conf;
	private long windowSizeMs;
	private long windowOffsetMs;

	private FileSystem fileSystem;
	private long currentWaterMark = Long.MIN_VALUE;
	private long nextWindowStart = Long.MIN_VALUE;
	private ListState<Tuple2<Long, Long>> watermartAndWindowStartListState;

	public HDFSFlagCommitterOperator(String baseHdfsPath, Configuration conf, long windowSizeMs, long windowOffsetMs) {
		this.baseHdfsPath = baseHdfsPath;
		this.windowSizeMs = windowSizeMs;
		this.windowOffsetMs = windowOffsetMs;
		this.conf = conf;
	}

	@Override
	public void open() throws Exception {
		super.open();
		ListStateDescriptor<Tuple2<Long, Long>> watermartAndWindowStartListStateDescriptor = new ListStateDescriptor("watermart_window_start_list",
			TypeInformation.of(new TypeHint<Tuple2<Long, Long>>(){}));
		watermartAndWindowStartListState = getOperatorStateBackend().getListState(watermartAndWindowStartListStateDescriptor);
		Iterator<Tuple2<Long, Long>> listStateIterator = watermartAndWindowStartListState.get().iterator();
		if (listStateIterator.hasNext()) {
			Tuple2<Long, Long> watermarkAndWindowStart = listStateIterator.next();
			currentWaterMark = watermarkAndWindowStart.f0;
			nextWindowStart = watermarkAndWindowStart.f1;
		}
	}

	@Override
	public void processElement(StreamRecord<T> streamRecord) throws Exception {
	}

	public void processWatermark(Watermark mark) throws Exception {
		if (this.timeServiceManager != null) {
			this.timeServiceManager.advanceWatermark(mark);
		}
		this.currentWaterMark = mark.getTimestamp();
		if (nextWindowStart == Long.MIN_VALUE) {
            //第一次计算 下一次窗口大小,通过 watermark来帮助计算
			nextWindowStart = getNextWindowStart(mark.getTimestamp());
		}
		this.output.emitWatermark(mark);
	}

	@Override
	public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
		//任务restart的时候可以恢复状态,避免一些flag文件被跳过
		List<Tuple2<Long, Long>> list = new ArrayList(1);
		list.add(new Tuple2<>(currentWaterMark, nextWindowStart));
		watermartAndWindowStartListState.update(list);
	}

	@Override
	public void notifyCheckpointComplete(long checkpointId) throws Exception {
		super.notifyCheckpointComplete(checkpointId);
        //当前watermark 已经超过下一次窗口的开始时间了,说明上次窗口已经被触发了,
        //然后又开始做cp了,说明文件都已经close了
		while (currentWaterMark >= nextWindowStart && nextWindowStart != Long.MIN_VALUE) {
			if (fileSystem == null) {
				HadoopFsFactory fsFactory = new HadoopFsFactory();
				fsFactory.configure(conf);
				fileSystem = fsFactory.create(new URI(baseHdfsPath));
			}
			long currentWindowStart = nextWindowStart - windowSizeMs;
			Path parentPath = new Path(baseHdfsPath, String.valueOf(currentWindowStart));
			if (fileSystem.exists(parentPath)) {
				Path doneFlag = new Path(parentPath, "/_SUCCESS");
				fileSystem.create(doneFlag, FileSystem.WriteMode.OVERWRITE).close();
				// watermark 可能跳变,在追lag的时候,所以要使用 window start来计算
				nextWindowStart = getNextWindowStart(nextWindowStart);
			} else {
			}
		}
	}

	private long getNextWindowStart(long timestamp) {
		long start = timestamp - (timestamp - windowOffsetMs + windowSizeMs) % windowSizeMs;
		return (start + windowSizeMs);
	}
}
