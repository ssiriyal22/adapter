package com.aa.nxop.autoconfiguration.kafka.consumer;

/**
 * RebalanceListener
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public interface RebalanceListener {
	
	void onEvent(RebalanceEvent event);
}