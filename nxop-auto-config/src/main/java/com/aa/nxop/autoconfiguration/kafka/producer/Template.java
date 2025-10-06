package com.aa.nxop.autoconfiguration.kafka.producer;

import java.util.Map;

/**
 * General interface for nxop messaging definitions using Kafka.
 * 
 * @author 976571
 * @version 1.0
 * @since 09/21/2025
 */
public interface Template {
	
	/**
	 * Publish message to Kafka
	 * 
	 * @param targetId ID of the pre-registered destination
	 * @param key Key for the publish record
	 * @param message Payload for the publish record
	 * @param headers Headers for the publish record
	 */
	void publishMessages(String targetId, String key, String message, Map<String, String> headers);
	
	/**
	 * Publish message to Kafka
	 * 
	 * @param targetId ID of the pre-registered destination
	 * @param topic Topic to which messages need to be send
	 * @param key Key for the publish record
	 * @param message Payload for the publish record
	 * @param headers Headers for the publish record
	 */
	void publishMessages(String targetId, String topic, String key, String message, Map<String, String> headers);
}
