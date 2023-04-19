package org.apache.flink.runtime.rest.messages.job.upgrade;

import org.apache.flink.runtime.rest.HttpMethodWrapper;
import org.apache.flink.runtime.rest.messages.EmptyResponseBody;
import org.apache.flink.runtime.rest.messages.JobMessageParameters;
import org.apache.flink.runtime.rest.messages.MessageHeaders;
import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

public class VertexUpgradeHeaders implements MessageHeaders<VertexUpgradeRequestBody, EmptyResponseBody, JobMessageParameters> {

	public static final String URL = "/jobs/:jobid/vertex/upgrade";

	private static final VertexUpgradeHeaders INSTANCE = new VertexUpgradeHeaders();

	private VertexUpgradeHeaders() {}

	public static VertexUpgradeHeaders getInstance() {
		return INSTANCE;
	}

	@Override
	public HttpMethodWrapper getHttpMethod() {
		return HttpMethodWrapper.POST;
	}

	@Override
	public String getTargetRestEndpointURL() {
		return URL;
	}

	@Override
	public Class<EmptyResponseBody> getResponseClass() {
		return EmptyResponseBody.class;
	}

	@Override
	public HttpResponseStatus getResponseStatusCode() {
		return HttpResponseStatus.ACCEPTED;
	}

	@Override
	public String getDescription() {
		return "upgrade vertex resource";
	}

	@Override
	public Class<VertexUpgradeRequestBody> getRequestClass() {
		return VertexUpgradeRequestBody.class;
	}

	@Override
	public JobMessageParameters getUnresolvedMessageParameters() {
		return new JobMessageParameters();
	}
}
