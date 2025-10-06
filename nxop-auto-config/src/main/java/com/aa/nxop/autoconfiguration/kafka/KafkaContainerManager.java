package com.aa.nxop.autoconfiguration.kafka;

import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.Consumer;
import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.ConsumerGroup;
import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.KafkaServerConfig;
import com.aa.nxop.autoconfiguration.kafka.consumer.ContainerManager;
import com.aa.nxop.autoconfiguration.kafka.consumer.SeekConfig;
import com.aa.nxop.autoconfiguration.kafka.consumer.SpringKafkaContainerManager;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.util.Assert;

/**
 * KafkaContainerManager
 * Class which creates and manages the Kafka message listener containers.
 * 
 * @author 976571
 * @version 1.0
 * @since 09/11/2025
 */

public class KafkaContainerManager {
	
	private static final Logger LOG = LoggerFactory.getLogger(KafkaContainerManager.class);
	
	private Map<String, ContainerManager> managers = new LinkedHashMap<String, ContainerManager>();
	private Map<String, ContainerManager> targets = new LinkedHashMap<String, ContainerManager>();
	private Map<String, List<String>> consumersByDestination = new LinkedHashMap<String, List<String>>();
	
	void initialize(ApplicationContext context, KafkaConfig config, KafkaServerConfig kafkaConfig) {
		for(ConsumerGroup consumerGroup : kafkaConfig.getConsumerGroups()) {
			for(Consumer consumer : consumerGroup.getConsumers()) {
				String containerKey = KafkaUtil.buildKey(kafkaConfig.getId(), consumer.getId());
				Assert.isNull(targets.get(containerKey),  "Another Kafka consumer exists with the same id - "+ containerKey);
				
				if(KafkaConfig.TYPE_SPRING_KAFKA.equals(kafkaConfig.getType().toLowerCase())) {
					ContainerManager manager = managers.get(KafkaConfig.TYPE_SPRING_KAFKA);
					if(manager == null) {
						if(KafkaUtil.classExists("org.springframework.kafka.listener.ConcurrentMessageListenerContainer") &&
								KafkaUtil.classExists("org.apache.kafka.clients.consumer.KafkaConsumer")) {
							manager = new SpringKafkaContainerManager(config);
							managers.put(KafkaConfig.TYPE_SPRING_KAFKA, manager);
						} else {
							LOG.error("Spring Kafka and Kafka client dependencies are missing. Please check your dependency definitions.");
							return;
						}
					}
					((SpringKafkaContainerManager)manager).initializeContainer(context, kafkaConfig, consumer);
					targets.put(containerKey, manager);
					
					List<String> consumerList = consumersByDestination.get(kafkaConfig.getId());
					if(consumerList == null) {
						consumerList = new ArrayList<>();
						consumersByDestination.put(kafkaConfig.getId(), consumerList);
					}
					consumerList.add(consumer.getId());
				} else {
					LOG.warn("Invalid destination type - '{}'; discarding it.", kafkaConfig.getType());
				}
			}
		}
	}
	
	/**
	 * Starts specific container.
	 * 
	 * @param destinationId
	 * @param consumerId
	 */
	public void start(String destinationId, String consumerId) {
		doStart(destinationId, consumerId, null);
	}

	/**
	 * Starts specific container with SeekConfig.
	 * 
	 * @param destinationId
	 * @param consumerId
	 * @param seekConfig
	 */
	public void start(String destinationId, String consumerId, SeekConfig seekConfig) {
		validateSeekConfig(seekConfig);
		doStart(destinationId, consumerId, seekConfig);
	}
	
	/**
	 * Starts specific container.
	 * 
	 * @param destinationId
	 * @param consumerId
	 * @param seekConfig
	 */
	private void doStart(String destinationId, String consumerId, SeekConfig seekConfig) {
		String containerKey = KafkaUtil.buildKey(destinationId, consumerId);
		if(targets.get(containerKey) != null) {
			targets.get(containerKey).start(destinationId, consumerId, seekConfig);
		} else {
			throw new IllegalArgumentException("No container found matching the input criteria.");
		}
	}
	
	/**
	 * Starts all containers in a specific destination.
	 * 
	 * @param destinationId
	 */
	public void startAll(String destinationId) {
		doStartAll(destinationId, null);
	}

	/**
	 * Starts all containers in a specific destination with SeekConfig.
	 * 
	 * @param destinationId
	 * @param seekConfig
	 */
	public void startAll(String destinationId, SeekConfig seekConfig) {
		validateSeekConfig(seekConfig);
		doStartAll(destinationId, seekConfig);
	}
	
	/**
	 * Starts all containers in a specific destination.
	 * 
	 * @param destinationId
	 * @param seekConfig
	 */
	private void doStartAll(String destinationId, SeekConfig seekConfig) {
		if(consumersByDestination.get(destinationId) != null) {
			consumersByDestination.get(destinationId).forEach(consumerId -> doStart(destinationId, consumerId, seekConfig));
		} else {
			throw new IllegalArgumentException("No container(s) found matching the input criteria.");
		}
	}
	
	/**
	 * Starts all containers.
	 */
	public void startAll() {
		doStartAll(null);
	}

	/**
	 * Starts all containers with SeekConfig.
	 * 
	 * @param seekConfig
	 */
	public void startAll(SeekConfig seekConfig) {
		validateSeekConfig(seekConfig);
		doStartAll(seekConfig);
	}
	
	/**
	 * Starts all containers.
	 * 
	 * @param seekConfig
	 */
	private void doStartAll(SeekConfig seekConfig) {
		if(!managers.isEmpty()) {
			managers.values().forEach(container -> container.startAll(seekConfig));
		}
	}
	
	/**
	 * Check whether provided SeekConfig is valid or not.
	 * 
	 * @param seekConfig
	 */
	private void validateSeekConfig(SeekConfig seekConfig) {
		if(seekConfig == null) {
			throw new IllegalArgumentException("SeekConfig is mandatory.");
		}
	}
	
	/**
	 * Stop specific container.
	 * 
	 * @param destinationId
	 * @param consumerId
	 */
	public void stop(String destinationId, String consumerId) {
		String containerKey = KafkaUtil.buildKey(destinationId, consumerId);
		if(targets.get(containerKey) != null) {
			targets.get(containerKey).stop(destinationId, consumerId);
		} else {
			throw new IllegalArgumentException("No container found matching the input criteria.");
		}
	}
	
	/**
	 * Stop all containers in a specific destination.
	 * 
	 * @param destinationId
	 */
	public void stopAll(String destinationId) {
		if(consumersByDestination.get(destinationId) != null) {
			consumersByDestination.get(destinationId).forEach(consumerId -> stop(destinationId, consumerId));
		} else {
			throw new IllegalArgumentException("No container(s) found matching the input criteria.");
		}
	}

	/**
	 * Stop all containers.
	 */
	public void stopAll() {
		if(!managers.isEmpty()) {
			managers.values().forEach(container -> container.stopAll());
		}
	}
}