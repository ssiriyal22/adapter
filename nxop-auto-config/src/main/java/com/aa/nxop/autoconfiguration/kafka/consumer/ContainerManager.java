package com.aa.nxop.autoconfiguration.kafka.consumer;

/**
 * General interface for Kafka container manager.
 *   
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public interface ContainerManager {

	/**
	 * Starts specific container.
	 * 
	 * @param destinationId
	 * @param consumerId
	 * @param seekConfig
	 */
	void start(String destinationId, String consumerId, SeekConfig seekConfig);

	/**
	 * Starts all containers.
	 * 
	 * @param seekConfig
	 */
	void startAll(SeekConfig seekConfig);
	
	/**
	 * Stop specific container.
	 * 
	 * @param destinationId
	 * @param consumerId
	 */
	void stop(String destinationId, String consumerId);
	
	/**
	 * Stop all containers.
	 */
	void stopAll();
}