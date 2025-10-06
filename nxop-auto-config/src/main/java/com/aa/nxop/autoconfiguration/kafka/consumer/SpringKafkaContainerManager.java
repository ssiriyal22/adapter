package com.aa.nxop.autoconfiguration.kafka.consumer;

import static org.apache.kafka.clients.admin.AdminClientConfig.SECURITY_PROTOCOL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.CLIENT_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.CONNECTIONS_MAX_IDLE_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.MAX_POLL_RECORDS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.common.config.SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS;
import static org.apache.kafka.common.config.SaslConfigs.SASL_JAAS_CONFIG;
import static org.apache.kafka.common.config.SaslConfigs.SASL_LOGIN_CALLBACK_HANDLER_CLASS;
import static org.apache.kafka.common.config.SaslConfigs.SASL_MECHANISM;
import static org.apache.kafka.common.security.auth.SecurityProtocol.SASL_SSL;

import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

import com.aa.nxop.autoconfiguration.kafka.KafkaConfig;
import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.Consumer;
import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.KafkaServerConfig;
import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.SeekOptions;
import com.aa.nxop.autoconfiguration.kafka.KafkaUtil;
import com.aa.nxop.autoconfiguration.kafka.auth.KafkaAuthManager;

/**
 * Container manager to create and manage for Spring Kafka containers.
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public final class SpringKafkaContainerManager implements ContainerManager {
	
	private SpringKafkaContainerMonitor monitor;
	private Map<String, ContainerHolder> containerMap = new LinkedHashMap<String, ContainerHolder>();
	
	public SpringKafkaContainerManager(KafkaConfig config) {
		monitor = new SpringKafkaContainerMonitor(config.getContainerMonitor());
	}
	
	public void initializeContainer(ApplicationContext context, KafkaServerConfig config, Consumer consumer) {
		String containerKey = KafkaUtil.buildKey(config.getId(), consumer.getId());
		Assert.isNull(containerMap.get(containerKey),  "Another Kafka consumer exists with the same id - "+ containerKey);
		
		if(!KafkaAuthManager.isProfileExists(config.getId()))  {
			KafkaAuthManager.registerProfile(config.getId(), config.getAuth());  //check the access key related code
		}
		
		ConsumerFactory<byte[], byte[]> consumerFactory =
						new DefaultKafkaConsumerFactory<>(buildConsumerConfig(config, consumer));
		
		ContainerProperties properties = buildContainerProperties(context, config, consumer);
		SpringKafkaMessageListener listener = (SpringKafkaMessageListener)properties.getMessageListener();
		ConcurrentMessageListenerContainer<byte[], byte[]> container =
										new ConcurrentMessageListenerContainer<>(consumerFactory, properties);
		if(consumer.getConfig().getConcurrency() > 0) {
			container.setConcurrency(consumer.getConfig().getConcurrency());
		}
		container.setBeanName(containerKey);		
		container.setCommonErrorHandler(new SpringKafkaErrorHandler(config.getId(), 
																	consumer.getId(), 
																	getErrorHandler(context, consumer), 
																	listener,
																	consumer.getConfig().getErrorMaxRetrys(),
																	consumer.getConfig().getErrorRetryDelayMs(),
																	monitor));
		container.setApplicationEventPublisher(new SpringKafkaApplicationEventPublisher(config.getId(), consumer.getId()));
		
		containerMap.put(containerKey, new ContainerHolder(container, listener));
		
		if(consumer.getConfig().isAutoStart()) {
			container.start();
			monitor.startMonitor();
		}
	}
	
	private Map<String, Object> buildConsumerConfig(KafkaServerConfig config, Consumer consumer) {
		Map<String, Object> properties = new HashMap<>();

		properties.put(BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServer());
		properties.put(CLIENT_ID_CONFIG, KafkaUtil.buildKey(config.getId(), consumer.getId()));
		properties.put(KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
		properties.put(VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
		if(config.getRequestTimeoutMs() != null && config.getRequestTimeoutMs() > 0) {
			properties.put(REQUEST_TIMEOUT_MS_CONFIG, config.getRequestTimeoutMs());
		}
		if(config.getConnectionMaxIdleMs() != null && config.getConnectionMaxIdleMs() > 0) {
			properties.put(CONNECTIONS_MAX_IDLE_MS_CONFIG, config.getConnectionMaxIdleMs());
		}
		
		properties.put(SECURITY_PROTOCOL_CONFIG, SASL_SSL.name);
		properties.put(SASL_MECHANISM, "AWS_MSK_IAM");
		properties.put(SASL_JAAS_CONFIG, "software.amazon.msk.auth.iam.IAMLoginModule required;");
		properties.put(SASL_CLIENT_CALLBACK_HANDLER_CLASS, config.getAuth().getSaslLoginCallbackHandlerClassName());
		
		properties.put(GROUP_ID_CONFIG, consumer.getGroupId());
		if(consumer.getConfig().getMaxPollRecords() > 0) {
			properties.put(MAX_POLL_RECORDS_CONFIG, consumer.getConfig().getMaxPollRecords());
		}
		properties.put(PARTITION_ASSIGNMENT_STRATEGY_CONFIG, consumer.getConfig().getPartitionAssignmentStrategy());
		if(consumer.getConfig().getMaxPollIntervalMs() > 0) {
			properties.put(MAX_POLL_INTERVAL_MS_CONFIG, consumer.getConfig().getMaxPollIntervalMs());
		}
		if(consumer.getConfig().getSessionTimeoutMs() > 0) {
			properties.put(SESSION_TIMEOUT_MS_CONFIG, consumer.getConfig().getSessionTimeoutMs());
		}
		if(consumer.getConfig().getHeartbeatIntervalMs() > 0) {
			properties.put(HEARTBEAT_INTERVAL_MS_CONFIG, consumer.getConfig().getHeartbeatIntervalMs());
		}
		properties.put(ENABLE_AUTO_COMMIT_CONFIG, consumer.getConfig().isAutoCommit());
		if(consumer.getConfig().getAutoCommitIntervalMs() > 0) {
			properties.put(AUTO_COMMIT_INTERVAL_MS_CONFIG, consumer.getConfig().getAutoCommitIntervalMs());
		}
		if(StringUtils.hasText(consumer.getConfig().getAutoOffsetReset())) {
			properties.put(AUTO_OFFSET_RESET_CONFIG, consumer.getConfig().getAutoOffsetReset());
		}
		
		return properties;
	}
	
	private ContainerProperties buildContainerProperties(ApplicationContext context, KafkaServerConfig config, Consumer consumer) {
		ContainerProperties containerProps = new ContainerProperties(consumer.getTopics().toArray(new String[0]));
		containerProps.setMessageListener(new SpringKafkaMessageListener(config.getId(), 
																		 consumer.getId(), 
																		 getBean(context, consumer.getListenerId(), EventListener.class),
																		 consumer.getSeekOptions()));
		if(consumer.getConfig().getPollTimeoutMs() > 0) {
			containerProps.setPollTimeout(consumer.getConfig().getPollTimeoutMs());
		}
		if(consumer.getConfig().getShutdownTimeoutMs() > 0) {
			containerProps.setShutdownTimeout(consumer.getConfig().getShutdownTimeoutMs());
		}
		containerProps.setConsumerRebalanceListener(new SpringKafkaRebalanceListener(config.getId(), 
																	 				 consumer.getId(), 
																	 				 getRebalanceListener(context, consumer)));
		containerProps.setAuthExceptionRetryInterval(Duration.ofMillis(consumer.getConfig().getAuthExceptionRetryIntervalMs()));
		containerProps.setRestartAfterAuthExceptions(consumer.getConfig().isRestartAfterAuthExceptions());
		if(consumer.getConfig().getIdleBetweenPollsMs() > 0) {
			containerProps.setIdleBetweenPolls(consumer.getConfig().getIdleBetweenPollsMs());
		}
		containerProps.setSyncCommits(consumer.getConfig().isSyncCommits());
		if(consumer.getConfig().getCommitRetries() > 0) {
			containerProps.setCommitRetries(consumer.getConfig().getCommitRetries());
		}
		containerProps.setIdleEventInterval(consumer.getConfig().getIdleEventIntervalMs());
		containerProps.setIdlePartitionEventInterval(consumer.getConfig().getIdlePartitionEventIntervalMs());
		
		return containerProps;
	}
	
	private ErrorHandler getErrorHandler(ApplicationContext context, Consumer consumer) {
		if(StringUtils.hasText(consumer.getConfig().getErrorHandler())) {
			return getBean(context, consumer.getConfig().getErrorHandler(), ErrorHandler.class);
		}
		return null;
	}

	private RebalanceListener getRebalanceListener(ApplicationContext context, Consumer consumer) {
		if(StringUtils.hasText(consumer.getConfig().getRebalanceListener())) {
			return getBean(context, consumer.getConfig().getRebalanceListener(), RebalanceListener.class);
		}
		return null;
	}
	
	@SuppressWarnings("unchecked")
	private <T> T getBean(ApplicationContext context, String beanName, Class<T> clazz) {
		if(context.containsBean(beanName)) {				
			Object object = context.getBean(beanName);
			if(clazz.isAssignableFrom(object.getClass())) {
				return (T) object;
			} else {
				throw new IllegalStateException("Bean with name '" + beanName + "' is not a type of " + clazz.getName());
			}
		} else {
			throw new IllegalStateException("No bean found with name - " + beanName);
		}
	}

	/**
	 * Starts specific container.
	 * 
	 * @param destinationId
	 * @param consumerId
	 * @param seekConfig
	 */
	public void start(String destinationId, String consumerId, SeekConfig seekConfig) {
		String containerKey = KafkaUtil.buildKey(destinationId, consumerId);
		if(containerMap.get(containerKey) != null) {
			monitor.startMonitor();
			containerMap.get(containerKey).start(seekConfig);
		} else {
			throw new IllegalArgumentException("No container found matching the input criteria.");
		}
	}

	/**
	 * Starts all containers.
	 * 
	 * @param seekConfig
	 */
	public void startAll(SeekConfig seekConfig) {
		if(!containerMap.isEmpty()) {
			monitor.startMonitor();
			containerMap.values().forEach(container -> container.start(seekConfig));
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
		if(containerMap.get(containerKey) != null) {
			monitor.removeContainer(destinationId, consumerId);
			containerMap.get(containerKey).stop();
		} else {
			throw new IllegalArgumentException("No container found matching the input criteria.");
		}
	}
	
	/**
	 * Stop all containers.
	 */
	public void stopAll() {
		if(!containerMap.isEmpty()) {
			monitor.stopMonitor();
			containerMap.values().forEach(container -> container.stop());			
		}
	}
	
	/**
	 * Private class which hold and manages container and listener.
	 * 
	 * @author 976571
	 * @version 1.0
	 * @since 09/18/2025
	 */
	private class ContainerHolder {
		
		private final ConcurrentMessageListenerContainer<byte[], byte[]> container;
		private final SpringKafkaMessageListener listener;
		
		ContainerHolder(ConcurrentMessageListenerContainer<byte[], byte[]> container,
						SpringKafkaMessageListener listener) {
			this.container = container;
			this.listener = listener;
		}

		@SuppressWarnings("unused")
		ConcurrentMessageListenerContainer<byte[], byte[]> getContainer() {
			return container;
		}

		@SuppressWarnings("unused")
		SpringKafkaMessageListener getListener() {
			return listener;
		}
		
		void start(SeekConfig seekConfig) {
			SeekOptions seekOptions = seekConfig != null ?  seekConfig.validateAndBuildSeekOptions() : null;
			listener.initializeSeekOptions(seekOptions);
			container.start();
		}

		void stop() {
			listener.resetSeekOptions();
			container.stop();
		}
	}
}