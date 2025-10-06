package com.aa.nxop.autoconfiguration.kafka.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;

import com.aa.nxop.autoconfiguration.transaction.TransactionContext;

/**
 * Class to handle application events emitted by Spring Kafka containers.
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public final class SpringKafkaApplicationEventPublisher implements ApplicationEventPublisher {
	
	private static final Logger LOG = LoggerFactory.getLogger(SpringKafkaApplicationEventPublisher.class);
	
	private final String destinationId;
	private final String consumerId;

	SpringKafkaApplicationEventPublisher(String destinationId, String consumerId) {
		this.destinationId = destinationId;
		this.consumerId = consumerId;
	}
	
	@Override
	public void publishEvent(Object event) {
		if(LOG.isTraceEnabled()) {
			TransactionContext.createTxId();
			
			LOG.trace("Spring Kafka application event received (destinationId={}, consumerId={}, event={}", 
					  destinationId, consumerId, event);
		}
	}
}