package com.aa.nxop.autoconfiguration.transaction;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;

/**
 * Filter which builds the {@link TransactionContext}
 *  
 * @author 976571
 * @version 1.0
 * @since 09/11/2025
 */

@Order(Ordered.HIGHEST_PRECEDENCE)
public class TransactionFilter implements Filter {
	
	private static final Logger LOG = LoggerFactory.getLogger(TransactionFilter.class);

	/**
	 * Sanitize input for logging by removing CR and LF characters.
	 */
	private String sanitizeHeader(String value) {
		if (value == null) return null;
		// Remove CR and LF and other control chars from input
		return value.replaceAll("[\\p{Cntrl}]", "");
	}

	@Override
	public void doFilter(final ServletRequest request, 
						 final ServletResponse response, 
						 final FilterChain chain)
						 throws IOException, ServletException {
		try {
			// Setting the transaction id to logging context.
			TransactionContext.setTxId(((HttpServletRequest)request).getHeader(TransactionContext.TXID_KEY));
		} catch (Exception e) {
			if(LOG.isDebugEnabled()) {
				LOG.debug("Error while creating TransactionContext", e);
			}
		}
		
		try {
			// Continue with the request. 
			chain.doFilter(request, response);
			if(LOG.isTraceEnabled()) {
				String authenticateHeader = ((HttpServletResponse)response).getHeader("WWW-Authenticate");
				if(authenticateHeader != null && 
						authenticateHeader.contains("Bearer") && 
							authenticateHeader.contains("error")) {
					LOG.trace("Invalid bearer token; error - {}, token - {}", 
							  authenticateHeader,
							sanitizeHeader(((HttpServletRequest)request).getHeader("Authorization")));
				}
			}
		} finally {
			// Clears the transaction id from the logging context.
			TransactionContext.removeTxId();
		}
	}
}