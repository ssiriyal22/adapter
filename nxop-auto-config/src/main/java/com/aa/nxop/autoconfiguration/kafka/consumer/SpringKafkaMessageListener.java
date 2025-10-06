package com.aa.nxop.autoconfiguration.kafka.consumer;

import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.util.CollectionUtils;
import org.springframework.util.StringUtils;

import com.aa.nxop.autoconfiguration.kafka.KafkaConfig;
import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.SeekOptions;
import com.aa.nxop.autoconfiguration.transaction.TransactionContext;

/**
 * Class to handle events/messages consumed by Spring Kafka containers.
 * This will create {@link ConsumerEvent} and deliver to the configured {@link EventListener}.
 * This will also perform the seek operations (if seek is enabled for this container/consumer).
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public final class SpringKafkaMessageListener implements MessageListener<byte[], byte[]>, ConsumerSeekAware {

	private static final Logger LOG = LoggerFactory.getLogger(SpringKafkaMessageListener.class);
	
	private final String destinationId;
	private final String consumerId;
	private final EventListener listener;
	private final SeekOptions originalSeekOptions;
	
	private boolean seekInitialized = false;
	private String seekTo;
	private long seekTime;
	private long seekCutoff;
	private Map<String, Boolean> processedTopicAndPartitions = new ConcurrentHashMap<>();

	SpringKafkaMessageListener(String destinationId, String consumerId, EventListener listener, SeekOptions seekOptions) {
		this.destinationId = destinationId;
		this.consumerId = consumerId;
		this.listener = listener;
		this.originalSeekOptions = seekOptions;
	}

	@Override
	public void onMessage(ConsumerRecord<byte[], byte[]> record) {
		TransactionContext.createTxId();
		invokeOnEvent(buildConsumerEvent(record, null), null);
	}
	
	void initializeSeekOptions(SeekOptions seekOptions) {
		if(!seekInitialized) {
			seekInitialized = true;			
			long currentTime = ZonedDateTime.now().toEpochSecond();
			SeekOptions localSeekOptions = seekOptions != null ? seekOptions : originalSeekOptions;
			
			seekTo = localSeekOptions.getSeekTo();
			if(localSeekOptions.getOriginalRelativeSeekTime() != null) {
				seekTime = (currentTime + localSeekOptions.getOriginalRelativeSeekTime()) * 1000;
			} else {
				seekTime = localSeekOptions.getAbsoluteSeekTime() != null ? localSeekOptions.getAbsoluteSeekTime() : 0;
			}
			
			if(localSeekOptions.getOriginalRelativeSeekCutoff() != null) {
				seekCutoff = (currentTime + localSeekOptions.getOriginalRelativeSeekCutoff()) * 1000;
			} else {
				seekCutoff = localSeekOptions.getAbsoluteSeekCutoff() != null ? localSeekOptions.getAbsoluteSeekCutoff() : 0;
			}
		}
	}
	
	void resetSeekOptions() {
		if(seekInitialized) {
			seekInitialized = false;
			synchronized (processedTopicAndPartitions) {
				processedTopicAndPartitions.clear();
			}
		}
	}
	
	ConsumerEvent buildConsumerEvent(ConsumerRecord<byte[], byte[]> record, String retryReason) {
		Map<String, byte[]> headers = new HashMap<>();
		record.headers().forEach(header -> addToHeaders(headers, header));
		
		ConsumerEvent event = new ConsumerEvent(destinationId, 
												consumerId, 
												record.topic(), 
												record.partition(), 
												record.offset(), 
												record.timestamp(), 
												record.timestampType() != null ? record.timestampType().name : null, 
												record.key(), 
												record.value(), 
												Collections.unmodifiableMap(headers),
												retryReason);
		return event;
	}
	
	private void addToHeaders(Map<String, byte[]> headers, Header header) {
		byte[] value = headers.put(header.key(), header.value());
		if(value != null) {
			LOG.warn("More than one header with same key - {}, updated with last one; discarded value - {}", 
					 header.key(), new String(value));
		}
	}
	
	void invokeOnEvent(ConsumerEvent event, Exception e) {
		listener.onEvent(event, e);
	}
	
	@Override
	public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {		
		if(StringUtils.hasText(seekTo) && 
				!CollectionUtils.isEmpty(assignments)) {
			TransactionContext.createTxId();
			
			if(System.currentTimeMillis() <= seekCutoff) {
				List<TopicPartition> partitions = new ArrayList<>();
				for(TopicPartition partition : assignments.keySet()) {
					synchronized (processedTopicAndPartitions) {
						if(processedTopicAndPartitions.get(partition.toString()) == null) {
							processedTopicAndPartitions.put(partition.toString(), true);
							partitions.add(partition);
						} else {
							LOG.info("Discarding partition seek as it is already seeked " + 
									 "(destinationId - {}, consumerId - {}, partition - {})", 
									 destinationId, consumerId, partition);
						}
					}
				}
				if(!partitions.isEmpty()) {
					LOG.info(buildSeekLog(),destinationId, consumerId, partitions, seekTo, seekTime);
					if(KafkaConfig.SEEK_TO_BEGIN.equals(seekTo)) {
						callback.seekToBeginning(partitions);
					} else if(KafkaConfig.SEEK_TO_END.equals(seekTo)) {
						callback.seekToEnd(partitions);
					} else {
						callback.seekToTimestamp(partitions, seekTime);
					}
				}
			} else {
				LOG.info("Discarding partition(s) seek as seek cutoff is past " + 
						 "(destinationId - {}, consumerId - {}, partitions - {}, seek-cutoff - {})", 
						 destinationId, consumerId, assignments.keySet(), seekCutoff);
			}
		}
	}
	
	private String buildSeekLog() {
		StringBuilder log = new StringBuilder("Seeking partitions(s) (destinationId - {}, consumerId - {}, partition - {}, seek-to - {}"); 
		if(KafkaConfig.SEEK_TO_TIMESTAMP.equals(seekTo)) {
			log.append(", seek-time - {}");
		}
		log.append(")");
		return log.toString();
	}
}