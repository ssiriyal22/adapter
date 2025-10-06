package com.aa.nxop.autoconfiguration.kafka.consumer;

import java.util.List;

/**
 * Model class to hold the re-balance event details.
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public final class RebalanceEvent {
	private final String destinationId;
	private final String consumerId;
	private final String eventType;
	private final List<PartitionInfo> partitions;
	
	public RebalanceEvent(String destinationId, 
				   		  String consumerId, 
				   		  String eventType, 
				   		  List<PartitionInfo> partitions) {
		this.destinationId = destinationId;
		this.consumerId = consumerId;
		this.eventType = eventType;
		this.partitions = partitions;
	}
	
	public String destinationId() {
		return destinationId;
	}

	public String consumerId() {
		return consumerId;
	}

	public String eventType() {
		return eventType;
	}

	public List<PartitionInfo> partitions() {
		return partitions;
	}
	
	@Override
	public String toString() {
		StringBuilder builder = new StringBuilder();
		builder.append("RebalanceEvent [")
			   .append("destinationId=").append(destinationId)
			   .append(", consumerId=").append(consumerId)
			   .append(", eventType=").append(eventType)
			   .append(", partitions=").append(partitions)
			   .append("]");
		return builder.toString();
	}

	public static final class PartitionInfo {
		private final String topic;
		private final int partition;
		
		PartitionInfo(String topic, int partition) {
			this.topic = topic;
			this.partition = partition;
		}

		public String topic() {
			return topic;
		}

		public int partition() {
			return partition;
		}

		@Override
		public String toString() {
			StringBuilder builder = new StringBuilder();
			builder.append("PartitionInfo [")
				   .append("topic=").append(topic)
				   .append(", partition=").append(partition)
				   .append("]");
			return builder.toString();
		}
	}
}