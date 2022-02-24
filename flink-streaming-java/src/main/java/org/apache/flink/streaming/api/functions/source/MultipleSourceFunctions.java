package org.apache.flink.streaming.api.functions.source;

import java.util.List;

/**
 * Support multiple source functions with same parallelism.
 * @param <T>
 */
public abstract class MultipleSourceFunctions<T> {
	private int parallelism = -1;

	// Source names or uids should be null or the size should be equal to source number.
	// Null element means no setting.
	private List<String> names;
	private List<String> uids;

	public abstract List<SourceFunction<T>> getSourceFunctions();

	public void setParallelism(int parallelism) {
		this.parallelism = parallelism;
	}

	public int getParallelism() {
		return parallelism;
	}

	public List<String> getNames() {
		return names;
	}

	public void setNames(List<String> names) {
		this.names = names;
	}

	public List<String> getUids() {
		return uids;
	}

	public void setUids(List<String> uids) {
		this.uids = uids;
	}
}
