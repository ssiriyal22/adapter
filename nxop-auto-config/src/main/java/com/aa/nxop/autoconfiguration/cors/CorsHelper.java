package com.aa.nxop.autoconfiguration.cors;

import java.util.HashMap;
import java.util.Map;
import org.springframework.util.StringUtils;

/**
 * CorsHelper.
 *
 * @author 976571
 * @version 1.0
 * @since 09/11/2025
 */

public class CorsHelper {
	
	protected final static String HEADER_ACAC = "Access-Control-Allow-Credentials";
	protected final static String HEADER_ACAO = "Access-Control-Allow-Origin";
	protected final static String HEADER_ACAM = "Access-Control-Allow-Methods";
	protected final static String HEADER_ACAH = "Access-Control-Allow-Headers";
	
	protected CorsProperties properties;
	
	public CorsHelper(CorsProperties properties) {
		this.properties = properties;
	}
	
	/**
	 * Created response headers.
	 * 
	 * @param method
	 * @param requestUri
	 * @param origin
	 * @param requestedMethod
	 * @param requestedHeaders
	 * @return
	 */

	protected Map<String, String> createAllowHeaders(String method, 
	                                                 String requestUri, 
	                                                 String origin, 
	                                                 String requestedMethod, 
	                                                 String requestedHeaders) {
		Map<String, String> allowHeaders = new HashMap<String, String>();		
		allowHeaders.put(HEADER_ACAC, "true");
		allowHeaders.put(HEADER_ACAO, origin);
		if(StringUtils.hasText(properties.getAllowedMethods())) {
			allowHeaders.put(HEADER_ACAM, properties.getAllowedMethods());
		} else {
			allowHeaders.put(HEADER_ACAM, requestedMethod);
		}
		if(StringUtils.hasText(properties.getAllowedHeaders())) {
			allowHeaders.put(HEADER_ACAH, properties.getAllowedHeaders());			
		} else {			
			allowHeaders.put(HEADER_ACAH, requestedHeaders);
		}
		
		return allowHeaders;
	}
	
	/**
	 * Check whether pre-flight request is allowed or not.
	 * 
	 * @param requestUri
	 * @param origin
	 * @param requestedMethod
	 * @param requestedHeaders
	 * @return
	 */
	protected boolean allowPreflight(String requestUri, 
	                                 String origin, 
	                                 String requestedMethod, 
	                                 String requestedHeaders) {
		return true;
	}
}