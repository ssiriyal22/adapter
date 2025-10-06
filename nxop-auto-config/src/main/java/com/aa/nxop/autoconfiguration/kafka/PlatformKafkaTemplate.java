package com.aa.nxop.autoconfiguration.kafka;

import java.util.LinkedHashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.Assert;

import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.KafkaServerConfig;
import com.aa.nxop.autoconfiguration.kafka.producer.ProducerStatusListener;
import com.aa.nxop.autoconfiguration.kafka.producer.SpringKafkaTemplate;
import com.aa.nxop.autoconfiguration.kafka.producer.Template;

/**
 * Generic nxop template, can be used to send messages to kafka.
 * Multiple destinations can be registered.
 * Route messages to the appropriate destination by providing an ID for the destination.
 *
 * @author 976571
 * @version 1.1
 * @since 09/21/2025
 */
public class PlatformKafkaTemplate {

	private static final Logger LOG = LoggerFactory.getLogger(PlatformKafkaTemplate.class);

	private Map<String, Template> targets = new LinkedHashMap<String, Template>();
	private Map<String, Template> templates = new LinkedHashMap<String, Template>();

	void registerTarget(KafkaServerConfig config) {
		registerTarget(config, null);
	}

	void registerTarget(KafkaServerConfig config, ProducerStatusListener statusListener) {
		Assert.isNull(targets.get(config.getId()),  "Another Kafka target exists with the same id - "+ config.getId());

		if(KafkaConfig.TYPE_SPRING_KAFKA.equals(config.getType().toLowerCase())) {
			Template template = templates.get(KafkaConfig.TYPE_SPRING_KAFKA);
			if(template == null) {
				if(KafkaUtil.classExists("org.springframework.kafka.core.KafkaTemplate") &&
						KafkaUtil.classExists("org.apache.kafka.clients.producer.KafkaProducer")) {
					template = new SpringKafkaTemplate();
					templates.put(KafkaConfig.TYPE_SPRING_KAFKA, template);
				} else {
					LOG.error("Spring Kafka and Kafka client dependencies are missing. Please check your dependency definitions.");
					return;
				}
			}
			((SpringKafkaTemplate)template).registerTarget(config, statusListener);
			targets.put(config.getId(), template);
		} else {
			LOG.warn("Invalid destination type - '{}'; discarding it.", config.getType());
		}
	}

	/**
	 * Publish message to kafka
	 *
	 * @param targetId ID of the pre-registered destination
	 * @param key Key for the kafka publish record
	 * @param message Payload for the kafka publish record
	 */
	public void publishMessages(String targetId, String key, String message) {
		Template template = targets.get(targetId);

		Assert.notNull(template, "No Kafka target was found matching id - " + targetId);

		template.publishMessages(targetId, key, message, null);
	}

	/**
	 * Publish message to kafka
	 *
	 * @param targetId ID of the pre-registered destination
	 * @param key Key for the kafka publish record
	 * @param message Payload for the kafka publish record
	 * @param headers Headers for the kafka publish record
	 */
	public void publishMessages(String targetId, String key, String message, Map<String, String> headers) {
		Template template = targets.get(targetId);

		Assert.notNull(template, "No Kafka target was found matching id - " + targetId);

		template.publishMessages(targetId, key, message, headers);
	}

	/**
	 * Publish message to kafka
	 *
	 * @param targetId ID of the pre-registered destination
	 * @param topic Topic to which messages need to be send
	 * @param key Key for the kafka publish record
	 * @param message Payload for the kafka publish record
	 */
	public void publishMessages(String targetId, String topic, String key, String message) {
		Template template = targets.get(targetId);

		Assert.notNull(template, "No Kafka target was found matching id - " + targetId);
		Assert.notNull(topic, "Topic is mandatory.");

		template.publishMessages(targetId, topic, key, message, null);
	}

	/**
	 * Publish message to kafka
	 *
	 * @param targetId ID of the pre-registered destination
	 * @param topic Topic to which messages need to be send
	 * @param key Key for the kafka publish record
	 * @param message Payload for the kafka publish record
	 * @param headers Headers for the kafka publish record
	 */
	public void publishMessages(String targetId, String topic, String key, String message, Map<String, String> headers) {
		Template template = targets.get(targetId);

		Assert.notNull(template, "No Kafka target was found matching id - " + targetId);
		Assert.notNull(topic, "Topic is mandatory.");

		template.publishMessages(targetId, topic, key, message, headers);
	}
}