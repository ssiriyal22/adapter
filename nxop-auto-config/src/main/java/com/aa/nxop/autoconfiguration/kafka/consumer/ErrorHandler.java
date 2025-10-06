package com.aa.nxop.autoconfiguration.kafka.consumer;

/**
 * ErrorHandler
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public interface ErrorHandler {
	
	void onError(String destinationId, String consumerId, Exception e);
}