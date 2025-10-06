package com.aa.nxop.autoconfiguration.kafka;

import com.aa.nxop.autoconfiguration.kafka.producer.ProducerStatusListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;

import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.KafkaServerConfig;
import org.springframework.util.Assert;

/**
 * Configures Kafka interaction beans to send and consume
 * 
 * @author 976571
 * @version 1.1
 * @since 09/17/2025
 */

@AutoConfiguration
@EnableConfigurationProperties(KafkaConfig.class)
public class KafkaAutoConfiguration {

	@Autowired
	private ApplicationContext context;

	/**
	 * Creates and configures a {@link KafkaContainerManager} bean.
	 *
	 * @param config the Kafka configuration properties
	 * @return a configured {@link KafkaContainerManager} instance
	 */

	@Bean
	@ConditionalOnProperty("nxop.kafka.destinations[0].bootstrap-server")
	public KafkaContainerManager KafkaContainerManager(KafkaConfig config){
		KafkaContainerManager containerManager  = new KafkaContainerManager();

		for(KafkaServerConfig kafkaConfig: config.getDestinations()) {
			containerManager.initialize(context, config, kafkaConfig);
		}

		return containerManager;
	}

	@Bean
	@ConditionalOnProperty("nxop.kafka.destinations[0].bootstrap-server")
	public PlatformKafkaTemplate platformKafkaTemplate(KafkaConfig config){
		PlatformKafkaTemplate nxopKafkaTemplate = new PlatformKafkaTemplate();

		for(KafkaServerConfig kafkaConfig: config.getDestinations()) {
			ProducerStatusListener statusListener = null;
			//If a StatusListener bean is provided, use this StatusListener for producer
			if(kafkaConfig.getProducer().getStatusListener() != null) {
				Object statusListenerObj =  context.getBean(kafkaConfig.getProducer().getStatusListener());
				Assert.isTrue(ProducerStatusListener.class.isAssignableFrom(statusListenerObj.getClass()),
						"StatusListener bean configured is not of type " + ProducerStatusListener.class.getName());
				statusListener = (ProducerStatusListener)statusListenerObj;
			}
			nxopKafkaTemplate.registerTarget(kafkaConfig, statusListener);
		}
		return nxopKafkaTemplate;
	}

}