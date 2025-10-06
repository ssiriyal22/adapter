package com.aa.nxop.autoconfiguration.kafka.producer;

import java.util.Map;

/**
 * Model class to hold publish status info.
 * 
 * @author 976571
 * @version 1.0
 * @since 09/21/2025
 */

public final class PublishStatus {
	
	private final String targetId;
	private final String topic;
	private final int partition;
	private final long offset;
	private final String key;
	private final String message;
	private final Map<String, String> headers;
	
	PublishStatus(String targetId, 
				  String topic, 
				  int partition, 
				  long offset, 
				  String key, 
				  String message, 
				  Map<String, String> headers) {
		this.targetId = targetId;
		this.topic = topic;
		this.partition = partition;
		this.offset = offset;
		this.key = key;
		this.message = message;
		this.headers = headers;
	}

	public String getTargetId() {
		return targetId;
	}

	public String getTopic() {
		return topic;
	}

	public int getPartition() {
		return partition;
	}

	public long getOffset() {
		return offset;
	}

	public String getKey() {
		return key;
	}

	public String getMessage() {
		return message;
	}

	public Map<String, String> getHeaders() {
		return headers;
	}

	@Override
	public String toString() {
		StringBuilder builder = new StringBuilder();
		builder.append("PublishStatus [")
			   .append("targetId=").append(targetId)
			   .append(", topic=").append(topic)
			   .append(", partition=").append(partition)
			   .append(", offset=").append(offset)
			   .append(", key=").append(key)
			   .append(", message=").append(message)
			   .append(", headers=").append(headers)
			   .append("]");
		return builder.toString();
	}
}