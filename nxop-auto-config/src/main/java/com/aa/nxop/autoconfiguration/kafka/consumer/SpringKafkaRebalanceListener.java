package com.aa.nxop.autoconfiguration.kafka.consumer;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.util.CollectionUtils;

import com.aa.nxop.autoconfiguration.kafka.consumer.RebalanceEvent.PartitionInfo;
import com.aa.nxop.autoconfiguration.transaction.TransactionContext;

/**
 * Class to handle re-balance events emitted by Spring Kafka containers.
 * This will create {@link RebalanceEvent} and deliver it to {@link RebalanceListener} if it is configured.
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public final class SpringKafkaRebalanceListener implements ConsumerAwareRebalanceListener {
	
	private static final Logger LOG = LoggerFactory.getLogger(SpringKafkaRebalanceListener.class);
	
	private static final String REVOKED_BEFORE_COMMIT = "revoked-before-commit";
	private static final String REVOKED_AFTER_COMMIT = "revoked-after-commit";
	private static final String PARTITIONS_ASSIGNED = "partitions-assigned";
	private static final String PARTITIONS_LOST = "partitions-lost";
	
	private final String destinationId;
	private final String consumerId;
	private final RebalanceListener listener;
	
	SpringKafkaRebalanceListener(String destinationId, String consumerId, RebalanceListener listener) {
		this.destinationId = destinationId;
		this.consumerId = consumerId;
		this.listener = listener;
	}
	
	@Override
	public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
		handleEvent(REVOKED_BEFORE_COMMIT, partitions);
	}

	@Override
	public void onPartitionsRevokedAfterCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
		handleEvent(REVOKED_AFTER_COMMIT, partitions);
	}

	@Override
	public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
		handleEvent(PARTITIONS_ASSIGNED, partitions);
	}

	@Override
	public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
		handleEvent(PARTITIONS_LOST, partitions);
	}    	
	
	private void handleEvent(String eventType, Collection<TopicPartition> partitions) {
		TransactionContext.createTxId();
		
		if(listener != null) {
			List<PartitionInfo> partitionList = new ArrayList<>();
			if(!CollectionUtils.isEmpty(partitions)) {
				partitions.forEach(p -> partitionList.add(new PartitionInfo(p.topic(), p.partition())));
			}
			RebalanceEvent event = new RebalanceEvent(destinationId, 
													  consumerId, 
													  eventType, 
													  Collections.unmodifiableList(partitionList));
			listener.onEvent(event);
		} else {
			LOG.debug("Rebalance triggered - (destinationId={}, consumerId={}, eventType={}, partitions={})", 
					  destinationId, consumerId, eventType, partitions);
		}
	}
}