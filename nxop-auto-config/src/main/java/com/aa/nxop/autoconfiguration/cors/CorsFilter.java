package com.aa.nxop.autoconfiguration.cors;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Map;
import java.util.Map.Entry;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.util.CollectionUtils;
import org.springframework.util.StringUtils;

/**
 * CorsFilter.
 *
 * @author 976571
 * @version 1.0
 * @since 09/11/2025
 */

@Order(Ordered.HIGHEST_PRECEDENCE + 1)
public class CorsFilter implements Filter {
	
	private CorsProperties properties;
	private CorsHelper helper;

	public CorsFilter(CorsProperties properties, CorsHelper helper) {
		this.properties = properties;
		this.helper = helper;
	}

	@Override
	public void doFilter(final ServletRequest request, 
						 final ServletResponse response, 
						 final FilterChain filterChain)
						 throws IOException, ServletException {
		
		HttpServletRequest req = (HttpServletRequest) request;
		HttpServletResponse resp = (HttpServletResponse) response;

		String method = req.getMethod();
		String requestUri = req.getRequestURI();
		String origin = req.getHeader("Origin");
		String requestedMethod = req.getHeader("Access-Control-Request-Method");
		String requestedHeaders = req.getHeader("Access-Control-Request-Headers");

		if(method.equals("OPTIONS")) {
			if(origin == null || properties.getAllowedOrigins().contains(origin)) {
				if(helper.allowPreflight(requestUri, origin, requestedMethod, requestedHeaders)) {
					addHeaders(resp, helper.createAllowHeaders(method, requestUri, origin, requestedMethod, requestedHeaders));
					resp.setStatus(HttpServletResponse.SC_OK);
					return;
				}				
			}
			resp.setStatus(HttpServletResponse.SC_FORBIDDEN);
			return;
		} else if(origin == null || properties.getAllowedOrigins().contains(origin)) {
			addHeaders(resp, helper.createAllowHeaders(method, requestUri, origin, requestedMethod, requestedHeaders));
		}
		
		filterChain.doFilter(request, response);
	}
	
	private void addHeaders(HttpServletResponse resp, Map<String, String> allowedHeaders) {
		if(!CollectionUtils.isEmpty(allowedHeaders)) {
			for(Entry<String, String> entry : allowedHeaders.entrySet()) {
				if(StringUtils.hasText(entry.getKey()) && StringUtils.hasText(entry.getValue())) {
					resp.addHeader(entry.getKey(), entry.getValue());
				}
			}
		}
	}
}