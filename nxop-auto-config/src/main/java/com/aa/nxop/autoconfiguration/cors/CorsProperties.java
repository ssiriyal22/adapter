package com.aa.nxop.autoconfiguration.cors;

import jakarta.annotation.PostConstruct;
import java.util.ArrayList;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * CorsProperties.
 * 
 * @author 976571
 * @version 1.0
 * @since 09/11/2025
 */

@ConfigurationProperties(prefix = "nxop.cors")
public class CorsProperties {
	
	private static final String HTTP_LOCALHOST = "http://localhost";
	private static final String HTTP_LOCALHOST_8080 = "http://localhost:8080";
	
	private final List<String> allowedOrigins = new ArrayList<String>();
	private String allowedMethods;
	private String allowedHeaders;

	public List<String> getAllowedOrigins() {
		return allowedOrigins;
	}
	
	public String getAllowedMethods() {
		return allowedMethods;
	}

	public void setAllowedMethods(String allowedMethods) {
		this.allowedMethods = allowedMethods;
	}

	public String getAllowedHeaders() {
		return allowedHeaders;
	}

	public void setAllowedHeaders(String allowedHeaders) {
		this.allowedHeaders = allowedHeaders;
	}

	@PostConstruct
	public void addDefaults() {
		if(allowedOrigins.isEmpty()) {
			allowedOrigins.add(HTTP_LOCALHOST);
			allowedOrigins.add(HTTP_LOCALHOST_8080);
		}
	}	
}