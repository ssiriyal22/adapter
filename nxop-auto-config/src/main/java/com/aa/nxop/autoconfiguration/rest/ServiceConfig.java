package com.aa.nxop.autoconfiguration.rest;

import com.aa.nxop.autoconfiguration.rest.EgressConfig.EndPoint;

public class ServiceConfig {

	private String name;
	private String uri;
	
	public ServiceConfig(EndPoint endPoint) {
		this.name = endPoint.getServiceName();
		this.uri = endPoint.getApiEndPoint();
	}
	
	/**
	 * @return the name
	 */
	public String getName() {
		return name;
	}

	/**
	 * @return the uri
	 */
	public String getUri() {
		return uri;
	}
}