package org.apache.flink.runtime.rest.handler.dynamicconfig;

import org.apache.flink.runtime.rest.messages.MessageParameters;
import org.apache.flink.runtime.rest.messages.MessagePathParameter;
import org.apache.flink.runtime.rest.messages.MessageQueryParameter;
import org.apache.flink.runtime.rest.messages.TriggerIdPathParameter;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;

/**
 * {@link MessageParameters} for polling the status of a dynamic config.
 */
public class DynamicConfigStatusMessageParameters extends MessageParameters {

	public final TriggerIdPathParameter triggerIdPathParameter = new TriggerIdPathParameter();

	@Override
	public Collection<MessagePathParameter<?>> getPathParameters() {
		return Arrays.asList(triggerIdPathParameter);
	}

	@Override
	public Collection<MessageQueryParameter<?>> getQueryParameters() {
		return Collections.emptySet();
	}
}
