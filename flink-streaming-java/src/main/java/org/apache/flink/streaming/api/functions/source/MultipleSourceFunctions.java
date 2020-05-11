package org.apache.flink.streaming.api.functions.source;

import java.util.List;

/**
 * Support multiple source functions with same parallelism.
 * @param <T>
 */
public abstract class MultipleSourceFunctions<T> {
	private int parallelism = -1;

	public abstract List<SourceFunction<T>> getSourceFunctions();

	public void setParallelism(int parallelism) {
		this.parallelism = parallelism;
	}

	public int getParallelism() {
		return parallelism;
	}
}
