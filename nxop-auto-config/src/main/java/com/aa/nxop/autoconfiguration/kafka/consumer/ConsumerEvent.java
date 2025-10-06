package com.aa.nxop.autoconfiguration.kafka.consumer;

import java.util.Map;

/**
 * Model class to hold the event details.
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public final class ConsumerEvent {
	
	private final String destinationId;
	private final String consumerId;
	private final String topic;
	private final int partition;
	private final long offset;
	private final long timestamp;
	private final String timestampType;
	private final byte[] key;
	private final byte[] message;
	private final Map<String, byte[]> headers;
	private final String retryReason;
	private int retryCount = 0;	
	
	private String keyAsString = null;
	private String messageAsString = null;
	
	public ConsumerEvent(String destinationId, 
				  		 String consumerId, 
				  		 String topic, 
				  		 int partition, 
				  		 long offset,
				  		 long timestamp, 
				  		 String timestampType,
								byte[] key,
								byte[] message,
				  		 Map<String, byte[]> headers,
				  		 String retryReason) {
		this.destinationId = destinationId;
		this.consumerId = consumerId;
		this.topic = topic;
		this.partition = partition;
		this.offset = offset;
		this.timestamp = timestamp;
		this.timestampType = timestampType;
		this.key = key;
		this.message = message;
		this.headers = headers;
		this.retryReason = retryReason;
	}

	public String destinationId() {
		return destinationId;
	}

	public String consumerId() {
		return consumerId;
	}

	public String topic() {
		return topic;
	}

	public int partition() {
		return partition;
	}

	public long offset() {
		return offset;
	}

	public long timestamp() {
		return timestamp;
	}

	public String timestampType() {
		return timestampType;
	}

	public byte[] key() {
		return key;
	}
	
	public String keyAsString() {
		if(key != null && key.length != 0 && keyAsString == null) {
			keyAsString = new String(key);
		}
		return keyAsString;
	}

	public byte[] message() {
		return message;
	}

	public String messageAsString() {
		if(message != null && message.length != 0 && messageAsString == null) {
			messageAsString = new String(message);
		}
		return messageAsString;
	}

	public Map<String, byte[]> headers() {
		return headers;
	}
	
	public String retryReason() {
		return retryReason;
	}
	
	public int retryCount() {
		return retryCount;
	}
	
	void incrementRetryCount() {
		retryCount++;
	}

	@Override
	public String toString() {
		StringBuilder builder = new StringBuilder();
		builder.append("ConsumerEvent [")
			   .append("destinationId=").append(destinationId)
			   .append(", consumerId=").append(consumerId)
			   .append(", topic=").append(topic)
			   .append(", partition=").append(partition)
			   .append(", offset=").append(offset)
			   .append(", timestamp=").append(timestamp)
			   .append(", timestampType=").append(timestampType)
			   .append(", key=").append((key != null && key.length != 0) ? new String(key) : null)
			   .append(", message=").append((message != null && message.length != 0) ? new String(message) : null)
			   .append(", headers=").append(headers)
			   .append(", retryReason=").append(retryReason)
			   .append(", retryCount=").append(retryCount)
			   .append("]");
		return builder.toString();
	}
}