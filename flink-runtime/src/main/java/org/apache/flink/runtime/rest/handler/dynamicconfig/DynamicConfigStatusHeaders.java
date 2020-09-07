package org.apache.flink.runtime.rest.handler.dynamicconfig;

import org.apache.flink.runtime.rest.HttpMethodWrapper;
import org.apache.flink.runtime.rest.handler.async.AsynchronousOperationInfo;
import org.apache.flink.runtime.rest.handler.async.AsynchronousOperationStatusMessageHeaders;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.TriggerIdPathParameter;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

/**
 * Message headers for polling the status of an ongoing dynamic config.
 */
public class DynamicConfigStatusHeaders extends
	AsynchronousOperationStatusMessageHeaders<AsynchronousOperationInfo, DynamicConfigStatusMessageParameters> {

	private static final DynamicConfigStatusHeaders INSTANCE = new DynamicConfigStatusHeaders();

	private static final String URL = String.format(
		"/dynamicConfig/:%s",
		TriggerIdPathParameter.KEY);

	private DynamicConfigStatusHeaders() {}

	@Override
	protected Class<AsynchronousOperationInfo> getValueClass() {
		return AsynchronousOperationInfo.class;
	}

	@Override
	public Class<EmptyRequestBody> getRequestClass() {
		return EmptyRequestBody.class;
	}

	@Override
	public HttpResponseStatus getResponseStatusCode() {
		return HttpResponseStatus.OK;
	}

	@Override
	public DynamicConfigStatusMessageParameters getUnresolvedMessageParameters() {
		return new DynamicConfigStatusMessageParameters();
	}

	@Override
	public HttpMethodWrapper getHttpMethod() {
		return HttpMethodWrapper.GET;
	}

	@Override
	public String getTargetRestEndpointURL() {
		return URL;
	}

	public static DynamicConfigStatusHeaders getInstance() {
		return INSTANCE;
	}

	@Override
	public String getDescription() {
		return "Returns the status of a dynamic config.";
	}
}
