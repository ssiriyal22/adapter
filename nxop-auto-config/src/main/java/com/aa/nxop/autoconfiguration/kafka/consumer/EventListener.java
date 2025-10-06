package com.aa.nxop.autoconfiguration.kafka.consumer;

/**
 * EventListener
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public interface EventListener {
	
	void onEvent(ConsumerEvent event);
	
	default void onEvent(ConsumerEvent event, Exception e) {
		onEvent(event);
	}
}