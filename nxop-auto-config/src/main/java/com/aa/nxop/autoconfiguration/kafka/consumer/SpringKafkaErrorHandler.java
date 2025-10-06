package com.aa.nxop.autoconfiguration.kafka.consumer;

import java.util.List;

import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.util.CollectionUtils;

import com.aa.nxop.autoconfiguration.transaction.TransactionContext;

/**
 * Class to handle errors emitted by Spring Kafka containers.
 * This will try re-deliver a failed message to the {@link SpringKafkaMessageListener}
 * for a configured number times after that it will discard the message.
 * For 'other' errors, it will inform the {@link SpringKafkaContainerMonitor} about
 * the failure, so that the monitor can take care of the container state.
 * This will also inform the {@link ErrorHandler} if configured about the 'other' error.
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public final class SpringKafkaErrorHandler implements CommonErrorHandler {
	
	private static final Logger LOG = LoggerFactory.getLogger(SpringKafkaErrorHandler.class);
	
	private static final String LISTENER_FAILURE = "listner-failure";
	private static final String COMMIT_FAILURE = "commit-failure";
	
	private final String destinationId;
	private final String consumerId;
	private final ErrorHandler handler;
	private final SpringKafkaMessageListener listener;
	private final int errorMaxRetrys;
	private final int errorRetryDelayMs;
	private final SpringKafkaContainerMonitor monitor;
	
	SpringKafkaErrorHandler(String destinationId, 
							String consumerId, 
							ErrorHandler handler, 
							SpringKafkaMessageListener listener,
							int errorMaxRetrys,
							int errorRetryDelayMs,
							SpringKafkaContainerMonitor monitor) {
		this.destinationId = destinationId;
		this.consumerId = consumerId;
		this.handler = handler;
		this.listener = listener;
		this.errorMaxRetrys = errorMaxRetrys;
		this.errorRetryDelayMs = errorRetryDelayMs;
		this.monitor = monitor;
	}
	
	@Override
	public boolean handleOne(Exception e, 
							 ConsumerRecord<?, ?> record, 
							 Consumer<?, ?> consumer, 
							 MessageListenerContainer container) {
		handleRecord(record, e);
		return true;
	}
	
	@Override
	public void handleRemaining(Exception e, 
								List<ConsumerRecord<?, ?>> records, 
								Consumer<?, ?> consumer, 
								MessageListenerContainer container) {
		if(!CollectionUtils.isEmpty(records)) {
			for(ConsumerRecord<?, ?> record : records) {
				if(!handleRecord(record, e)) {
					break;
				}
			}
		}
	}
	
	@Override
	public void handleOtherException(Exception e, 
									 Consumer<?, ?> consumer, 
									 MessageListenerContainer container, 
									 boolean batchListener) {
		monitor.addContainer(destinationId, consumerId, container);
		
		TransactionContext.createTxId();
		if(handler != null) {
			try {
				handler.onError(destinationId, consumerId, e);
			} catch (Throwable t) {
				LOG.error("Error from ErrorHandler.onError (destinationId - {}, consumerId - {})",
						  destinationId, consumerId, t);
			}
		} else {
			LOG.error("Unexpected error from the container (destinationId - {}, consumerId - {})", 
					  destinationId, consumerId, e);
		}
	}
	
	@SuppressWarnings("unchecked")
	private boolean handleRecord(ConsumerRecord<?, ?> record, Exception e) {
		String retryReason = null;
		if(e != null) {
			retryReason = e instanceof CommitFailedException ? COMMIT_FAILURE : LISTENER_FAILURE;
		}
		ConsumerEvent event =  listener.buildConsumerEvent((ConsumerRecord<byte[], byte[]>)record, retryReason);
		for(int i = 0; i < errorMaxRetrys; i++) {
			event.incrementRetryCount();
			LOG.info("Retry #({}/{}) for (destinationId={}, consumerId={}, topic={}, partition={}, offset={}).", 
					 event.retryCount(), errorMaxRetrys, destinationId, consumerId, event.topic(), event.partition(), event.offset());
			try {
				listener.invokeOnEvent(event, e);
				return true;
			} catch (Throwable t) {
				try {
					Thread.sleep(errorRetryDelayMs);
				} catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
					return false;
				}
			}
		}
		LOG.error("Exhausted after {} retries for (destinationId={}, consumerId={}, topic={}, partition={}, offset={}); discarding event. Original exception - ",
				  errorMaxRetrys, destinationId, consumerId, event.topic(), event.partition(), event.offset(), e);
		return true;
	}
}