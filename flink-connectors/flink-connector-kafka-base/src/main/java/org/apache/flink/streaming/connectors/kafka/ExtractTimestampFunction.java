package org.apache.flink.streaming.connectors.kafka;

import org.apache.flink.api.common.functions.Function;

import java.io.Serializable;

/**
 * Interface for implementing user defined extract timestamp functionality.
 */
public interface ExtractTimestampFunction<T> extends Function, Serializable {

	long extractTimestamp(T value) throws Exception;
}
