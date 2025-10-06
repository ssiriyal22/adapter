package com.aa.nxop.autoconfiguration.kafka.producer;

import static org.apache.kafka.clients.admin.AdminClientConfig.SECURITY_PROTOCOL_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.BATCH_SIZE_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.CLIENT_ID_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.COMPRESSION_TYPE_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.CONNECTIONS_MAX_IDLE_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.LINGER_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.common.config.SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS;
import static org.apache.kafka.common.config.SaslConfigs.SASL_JAAS_CONFIG;
import static org.apache.kafka.common.config.SaslConfigs.SASL_MECHANISM;
import static org.apache.kafka.common.security.auth.SecurityProtocol.SASL_SSL;

import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.KafkaServerConfig;
import com.aa.nxop.autoconfiguration.kafka.auth.KafkaAuthManager;
import com.aa.nxop.autoconfiguration.transaction.TransactionContext;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/**
 * Spring Kafka client/template, to send messages to Kafka. Multiple destinations can be registered.
 * Route messages to the appropriate destination by providing an ID for the destination
 *
 * @author 976571
 * @version 1.1
 * @since 09/21/2025
 */

public final class SpringKafkaTemplate implements Template {

  private static final Logger LOG = LoggerFactory.getLogger(SpringKafkaTemplate.class);

  private final Map<String, KafkaTarget> targets = new LinkedHashMap<String, KafkaTarget>();

  public void registerTarget(KafkaServerConfig config) {
    registerTarget(config, null);
  }

  public void registerTarget(KafkaServerConfig config, ProducerStatusListener statusListener) {
    Assert.isTrue(targets.get(config.getId()) == null,
        "Another Kafka target exists with the same id - " + config.getId());

    if (!KafkaAuthManager.isProfileExists(config.getId())) {
      KafkaAuthManager.registerProfile(config.getId(), config.getAuth());
    }

    ProducerFactory<String, String> producerFactory =
        new DefaultKafkaProducerFactory<>(buildProducerConfig(config));
    KafkaTemplate<String, String> kafkaTemplate = new KafkaTemplate<>(producerFactory);
    kafkaTemplate.setProducerListener(
        new SpringKafkaProducerListener(config.getId(), statusListener));

    KafkaTarget kafkaTarget = new KafkaTarget();
    kafkaTarget.setId(config.getId());
    kafkaTarget.setKafkaTemplate(kafkaTemplate);
    kafkaTarget.setTopic(config.getProducer().getTopic());

    targets.put(config.getId(), kafkaTarget);
    LOG.info("Registered Kafka target with id: {}", config.getId());
  }

  private Map<String, Object> buildProducerConfig(KafkaServerConfig config) {
    Map<String, Object> properties = new HashMap<>();

    properties.put(BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServer());
    properties.put(CLIENT_ID_CONFIG, config.getId());
    properties.put(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    properties.put(VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    if (config.getRequestTimeoutMs() != null && config.getRequestTimeoutMs() > 0) {
      properties.put(REQUEST_TIMEOUT_MS_CONFIG, config.getRequestTimeoutMs());
    }
    if (config.getConnectionMaxIdleMs() != null && config.getConnectionMaxIdleMs() > 0) {
      properties.put(CONNECTIONS_MAX_IDLE_MS_CONFIG, config.getConnectionMaxIdleMs());
    }

    properties.put(SECURITY_PROTOCOL_CONFIG, SASL_SSL.name);
    properties.put(SASL_MECHANISM, "AWS_MSK_IAM");
    properties.put(SASL_JAAS_CONFIG, "software.amazon.msk.auth.iam.IAMLoginModule required;");
    properties.put(SASL_CLIENT_CALLBACK_HANDLER_CLASS,
        "software.amazon.msk.auth.iam.IAMClientCallbackHandler");

    if (config.getProducer().getDeliveryTimeoutMs() != null
        && config.getProducer().getDeliveryTimeoutMs() > 0) {
      properties.put(DELIVERY_TIMEOUT_MS_CONFIG, config.getProducer().getDeliveryTimeoutMs());
    }
    if (config.getProducer().isDisableBatch() != null && config.getProducer().isDisableBatch()) {
      properties.put(BATCH_SIZE_CONFIG, 0);
    } else {
      if (config.getProducer().getBatchSize() != null && config.getProducer().getBatchSize() > 0) {
        properties.put(BATCH_SIZE_CONFIG, config.getProducer().getBatchSize());
      }
      if (config.getProducer().getLingerMs() != null && config.getProducer().getLingerMs() > 0) {
        properties.put(LINGER_MS_CONFIG, config.getProducer().getLingerMs());
      }
    }
    if (StringUtils.hasText(config.getProducer().getCompressionType())) {
      properties.put(COMPRESSION_TYPE_CONFIG, config.getProducer().getCompressionType());
    }

    return properties;
  }

  /**
   * Publish message to kafka
   *
   * @param targetId ID of the pre-registered destination
   * @param key      Key for the Kafka publish record
   * @param message  Payload for the Kafka publish record
   * @param headers  Headers for the Kafka publish record
   */

  @Override
  public void publishMessages(String targetId, String key, String message,
      Map<String, String> headers) {
    if (targets.isEmpty()) {
      LOG.error("No Kafka targets registered. Available targets: none");
    } else {
      LOG.info("Available Kafka target IDs: {}", targets.keySet());
    }
    KafkaTarget target = targets.get(targetId);

    Assert.notNull(target, "No Kafka target was found matching id - " + targetId);
    Assert.notNull(target.getTopic(),
        "No topic is configured. Either configure a topic or use the overriden publishMessages() method.");

    publishMessages(target, target.getTopic(), key, message, headers);
  }

  /**
   * Publish message to kafka
   *
   * @param targetId ID of the pre-registered destination
   * @param topic    Topic to which messages need to be send
   * @param key      Key for the Kafka publish record
   * @param message  Payload for the Kafka publish record
   * @param headers  Headers for the Kafka publish record
   */

  @Override
  public void publishMessages(String targetId, String topic, String key, String message,
      Map<String, String> headers) {
    KafkaTarget target = targets.get(targetId);

    Assert.notNull(target, "No Kafka target was found matching id - " + targetId);
    Assert.notNull(topic, "Topic is mandatory.");

    publishMessages(target, topic, key, message, headers);
  }

  /**
   * Publish message to kafka
   *
   * @param target  The pre-registered destination
   * @param topic   Topic to which messages need to be send
   * @param key     Key for the Kafka publish record
   * @param message Payload for the Kafka publish record
   * @param headers Headers for the Kafka publish record
   */

  private void publishMessages(KafkaTarget target, String topic, String key, String message,
      Map<String, String> headers) {
    List<Header> recordHeaders = new ArrayList<>();
    if (headers != null) {
      for (Entry<String, String> entry : headers.entrySet()) {
        Assert.notNull(entry.getKey(), "Header key cannot be null.");
        if (TransactionContext.TXID_KEY.equals(entry.getKey())) {
          LOG.warn("'{}' is a reserved key; discarding it.", entry.getKey());
        } else {
          recordHeaders.add(new RecordHeader(entry.getKey(),
              entry.getValue() != null ? entry.getValue().getBytes() : null));
        }
      }
    }
    enrichRecordHeadersWithTx(recordHeaders);
    final ProducerRecord<String, String> record =
        new ProducerRecord<>(topic, null, key, message, recordHeaders);
    target.getKafkaTemplate().send(record);
  }

  private void enrichRecordHeadersWithTx(List<Header> recordHeaders) {
    if (TransactionContext.getTxId() != null) {
      recordHeaders.add(
          new RecordHeader(TransactionContext.TXID_KEY, TransactionContext.getTxId().getBytes()));
    }
  }

  private class KafkaTarget {

    private String id;
    private String topic;
    private KafkaTemplate<String, String> kafkaTemplate;

    @SuppressWarnings("unused")
    public String getId() {
      return id;
    }

    public void setId(String id) {
      this.id = id;
    }

    public KafkaTemplate<String, String> getKafkaTemplate() {
      return kafkaTemplate;
    }

    public void setKafkaTemplate(KafkaTemplate<String, String> kafkaTemplate) {
      this.kafkaTemplate = kafkaTemplate;
    }

    public String getTopic() {
      return topic;
    }

    public void setTopic(String topic) {
      this.topic = topic;
    }
  }
}
