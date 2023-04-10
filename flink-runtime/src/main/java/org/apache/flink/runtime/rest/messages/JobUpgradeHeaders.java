package org.apache.flink.runtime.rest.messages;

import org.apache.flink.runtime.rest.HttpMethodWrapper;
import org.apache.flink.runtime.rest.messages.job.JobSubmitRequestBody;
import org.apache.flink.runtime.rest.messages.job.JobSubmitResponseBody;
import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

public class JobUpgradeHeaders implements MessageHeaders<JobSubmitRequestBody, JobSubmitResponseBody, JobMessageParameters> {

	public static final String URL = "/jobs/:jobid/upgrade";

	private static final JobUpgradeHeaders INSTANCE = new JobUpgradeHeaders();

	private JobUpgradeHeaders() {}

	@Override
	public Class<JobSubmitRequestBody> getRequestClass() {
		return JobSubmitRequestBody.class;
	}

	@Override
	public Class<JobSubmitResponseBody> getResponseClass() {
		return JobSubmitResponseBody.class;
	}

	@Override
	public HttpResponseStatus getResponseStatusCode() {
		return HttpResponseStatus.ACCEPTED;
	}

	@Override
	public JobMessageParameters getUnresolvedMessageParameters() {
		return new JobMessageParameters();
	}

	@Override
	public HttpMethodWrapper getHttpMethod() {
		return HttpMethodWrapper.POST;
	}

	@Override
	public String getTargetRestEndpointURL() {
		return URL;
	}

	public static JobUpgradeHeaders getInstance() {
		return INSTANCE;
	}

	@Override
	public String getDescription() {
		return "Update a job.";
	}

	@Override
	public boolean acceptsFileUploads() {
		return true;
	}
}
