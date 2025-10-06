package com.aa.nxop.autoconfiguration.kafka;

import com.aa.nxop.utils.JSONParserUtil;
import jakarta.annotation.PostConstruct;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.security.auth.AuthenticateCallbackHandler;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.StringUtils;

/**
 * KafkaConfig.
 *
 * @author 976571
 * @version 1.1
 * @since 09/17/2025
 */

@ConfigurationProperties("nxop.kafka")
public class KafkaConfig {
  public static final String AUTH_CALLBACK_HANDLER_CLASS_NAME =
      "org.apache.kafka.common.security.auth.AuthenticateCallbackHandler";

  public static final String TYPE_SPRING_KAFKA = "spring-kafka";
  public static final String SEEK_TO_BEGIN = "begin";
  public static final String SEEK_TO_END = "end";
  public static final String SEEK_TO_TIMESTAMP = "timestamp";
  public static final List<String> ALLOWED_SEEK_TOS =
      Arrays.asList(SEEK_TO_BEGIN, SEEK_TO_END, SEEK_TO_TIMESTAMP);

  private static final int DEFAULT_MONITOR_DELAY_START_MS = 30000;
  private static final int DEFAULT_MONITOR_FREQUENCY_MS = 120000;
  private static final int DEFAULT_MONITOR_SLEEP_MS = 5000;

  private static final int KAFKA_DEFAULT_SESSION_TIMEOUT_MS = 45000;
  private static final int KAFKA_DEFAULT_MAX_POLL_INTERVAL = 300000;

  private static final String DEFAULT_TYPE = TYPE_SPRING_KAFKA;
  private static final String DEFAULT_AUTH_HANDLER_CLASS_NAME =
      "com.aa.nxop.autoconfiguration.kafka.auth.CustomAuthenticateCallbackHandler";
  private static final boolean DEFAULT_AUTO_START = false;
  private static final String DEFAULT_PARTITION_STRATEGY_CLASS_NAME =
      "org.apache.kafka.clients.consumer.CooperativeStickyAssignor";
  private static final int DEFAULT_ERROR_MAX_RETRYS = 10;
  private static final int DEFAULT_ERROR_RETRY_DELAY_MS = 1000;
  private static final int DEFAULT_AUTH_EXP_RETRY_INTERVAL_MS = 5000;
  private static final boolean DEFAULT_RESTART_AFTER_AUTH_EXP = false;
  private static final boolean DEFAULT_AUTO_COMMIT = false;
  private static final boolean DEFAULT_SYNC_COMMITS = false;
  private static final long DEFAULT_IDLE_EVENT_INTERVAL_MS = 0;
  private static final long DEFAULT_IDLE_PARTITION_EVENT_INTERVAL_MS = 0;

  private static final int DEFAULT_SO_SEEK_CUTOFF = 300; // in seconds

  private static final List<String> allowedTypes = List.of(TYPE_SPRING_KAFKA);
  private static final List<String> allowedCompressionTypes =
      Arrays.asList("gzip", "snappy", "lz4", "zstd");
  private static final List<String> allowedAutoOffsetResets = Arrays.asList("latest", "earliest");

  private static final String SEEK_TIME_FORMAT = "yyyy-MM-dd HH:mm:ss";
  private static final DateTimeFormatter SEEK_FORMATTER =
      DateTimeFormatter.ofPattern(SEEK_TIME_FORMAT).withZone(ZoneId.of("UTC"));

  private final FailoverPublisher failoverPublisher = new FailoverPublisher();
  private final ContainerMonitor containerMonitor = new ContainerMonitor();
  private final List<KafkaServerConfig> destinations = new ArrayList<KafkaServerConfig>();

  public FailoverPublisher getFailoverPublisher() {
    return failoverPublisher;
  }

  public ContainerMonitor getContainerMonitor() {
    return containerMonitor;
  }

  public List<KafkaServerConfig> getDestinations() {
    return destinations;
  }

  @PostConstruct
  public void validateAndProcess() {
    processContainerMonitor(containerMonitor);
    List<String> destinationIds = new ArrayList<>();
    for (KafkaServerConfig destination : destinations) {
      validateAndProcessDestination(destination, destinationIds);
    }
  }

  private void processContainerMonitor(ContainerMonitor monitor) {
    if (monitor.getDelayStartMs() <= 0) {
      monitor.setDelayStartMs(DEFAULT_MONITOR_DELAY_START_MS);
    }
    if (monitor.getFrequencyMs() <= 0) {
      monitor.setFrequencyMs(DEFAULT_MONITOR_FREQUENCY_MS);
    }
    if (monitor.getSleepMs() <= 0) {
      monitor.setSleepMs(DEFAULT_MONITOR_SLEEP_MS);
    }
  }

  private void validateAndProcessDestination(KafkaServerConfig config,
      List<String> destinationIds) {
    if (!StringUtils.hasText(config.getId())) {
      throw new IllegalArgumentException("ID is a mandatory in an kafka destination.");
    }
    if (destinationIds.contains(config.getId())) {
      throw new IllegalArgumentException(
          "Another Kafka destination exists with the same ID - " + config.getId());
    }
    destinationIds.add(config.getId());

    if (StringUtils.hasText(config.getParentId())) {
      return;
    }

    validateAndProcessDestination(config);
  }

  private void validateAndProcessDestination(KafkaServerConfig config) {
    if (!StringUtils.hasText(config.getType())) {
      config.setType(DEFAULT_TYPE);
    }
    if (!allowedTypes.contains(config.getType())) {
      throw new IllegalArgumentException(
          "Invalid type for kafka destination with ID - " + config.getId() + ". Valid types are - "
              + allowedTypes);
    }

    if (!StringUtils.hasText(config.getBootstrapServer())) {
      throw new IllegalArgumentException(
          "Bootstrap server is mandatory for kafka destination with ID - " + config.getId());
    }

    validateAndProcessAuth(config.getId(), config.getAuth());

    validateProducer(config.getId(), config.getProducer());

    List<String> consumerIds = new ArrayList<>();
    config.getConsumerGroups()
        .forEach(cg -> validateAndProcessConsumerGroup(config.getId(), cg, consumerIds));
  }

  private void validateAndProcessAuth(String id, AWSAuthConfig auth) {
    if (!StringUtils.hasText(auth.getRegion())) {
      throw new IllegalArgumentException(
          "Access key is missing. Either (access key, secret access key & region) "
              + "is mandatory for kafka destination with ID - " + id);
    }
    if (StringUtils.hasText(auth.getSaslLoginCallbackHandlerClassName())) {
      try {
        Class<?> handlerClass = Class.forName(auth.getSaslLoginCallbackHandlerClassName());
        if (KafkaUtil.classExists(AUTH_CALLBACK_HANDLER_CLASS_NAME)) {
          if (!AuthenticateCallbackHandler.class.isAssignableFrom(handlerClass)) {
            throw new IllegalArgumentException(
                "SASLLoginCallbackHandlerClassName is invalid for destination with ID - " + id
                    + ". " + auth.getSaslLoginCallbackHandlerClassName() + " is not a subclass of "
                    + AuthenticateCallbackHandler.class.getName());
          }
        }
      } catch (ClassNotFoundException e) {
        throw new IllegalArgumentException(
            "SASLLoginCallbackHandlerClassName invalid for destination with ID - " + id, e);
      }
    } else {
      auth.setSaslLoginCallbackHandlerClassName(DEFAULT_AUTH_HANDLER_CLASS_NAME);
    }
  }

  private void validateProducer(String id, Producer producer) {
    if (StringUtils.hasText(producer.getCompressionType()) && !allowedCompressionTypes.contains(
        producer.getCompressionType())) {
      throw new IllegalArgumentException(
          "Invalid compression type for kafka destination with ID - " + id
              + ". Valid compression types are - " + allowedCompressionTypes);
    }
  }

  private void validateAndProcessConsumerGroup(String id, ConsumerGroup consumerGroup,
      List<String> consumerIds) {
    if (consumerGroup.getConsumers().isEmpty()) {
      throw new IllegalArgumentException("Consumer is missing for kafka destination with ID - " + id
          + ". At least one consumer is mandatory in each consumer-group");
    }
    consumerGroup.getConsumers()
        .forEach(consumer -> validateAndProcessConsumer(id, consumerGroup, consumer, consumerIds));
  }

  private void validateAndProcessConsumer(String id, ConsumerGroup consumerGroup, Consumer consumer,
      List<String> consumerIds) {
    mergeConsumerGroupConfigWithConsumer(consumerGroup, consumer);

    if (!StringUtils.hasText(consumer.getId())) {
      throw new IllegalArgumentException(
          "Consumer ID is mandatory for all consumers for kafka destination with ID - " + id);
    }
    if (consumerIds.contains(consumer.getId())) {
      throw new IllegalArgumentException("Another consumer with same id '" + consumer.getId()
          + "' exists for kafka destination with ID - " + id);
    }
    consumerIds.add(consumer.getId());
    if (!StringUtils.hasText(consumer.getGroupId())) {
      throw new IllegalArgumentException(
          "Group id is mandatory for consumer with ID - " + consumer.getId());
    }
    consumer.setGroupId(consumer.getGroupId().toLowerCase());
    if (!StringUtils.hasText(consumer.getListenerId())) {
      throw new IllegalArgumentException(
          "Listener id is mandatory for consumer with ID - " + consumer.getId());
    }
    if (consumer.getTopics().isEmpty()) {
      throw new IllegalArgumentException(
          "At-least one topic is mandatory for consumer with ID - " + consumer.getId());
    }

    validateAndProcessConfig(consumer.getId(), consumer.getConfig());

    mergeConsumerGroupSeekOptionsWithConsumer(consumerGroup, consumer);
    validateAndProcessSeekOptions(consumer.getId(), consumer.getSeekOptions());
  }

  private void mergeConsumerGroupConfigWithConsumer(ConsumerGroup consumerGroup,
      Consumer consumer) {
    if (!StringUtils.hasText(consumer.getGroupId())) {
      consumer.setGroupId(consumerGroup.getGroupId());
    }
    if (!StringUtils.hasText(consumer.getListenerId())) {
      consumer.setListenerId(consumerGroup.getListenerId());
    }

    ConsumerConfig groupConfig = consumerGroup.getConfig();
    ConsumerConfig config = consumer.getConfig();
    if (config.getConcurrency() <= 0) {
      config.setConcurrency(groupConfig.getConcurrency());
    }
    if (config.getMaxPollRecords() <= 0) {
      config.setMaxPollRecords(groupConfig.getMaxPollRecords());
    }
    if (config.getPollTimeoutMs() <= 0) {
      config.setPollTimeoutMs(groupConfig.getPollTimeoutMs());
    }
    if (config.getShutdownTimeoutMs() <= 0) {
      config.setShutdownTimeoutMs(groupConfig.getShutdownTimeoutMs());
    }
    if (config.isAutoStart() == null) {
      config.setAutoStart(groupConfig.isAutoStart());
    }
    if (!StringUtils.hasText(config.getPartitionAssignmentStrategy())) {
      config.setPartitionAssignmentStrategy(groupConfig.getPartitionAssignmentStrategy());
    }
    if (!StringUtils.hasText(config.getRebalanceListener())) {
      config.setRebalanceListener(groupConfig.getRebalanceListener());
    }
    if (!StringUtils.hasText(config.getErrorHandler())) {
      config.setErrorHandler(groupConfig.getErrorHandler());
    }
    if (config.getErrorMaxRetrys() <= 0) {
      config.setErrorMaxRetrys(groupConfig.getErrorMaxRetrys());
    }
    if (config.getErrorRetryDelayMs() <= 0) {
      config.setErrorRetryDelayMs(groupConfig.getErrorRetryDelayMs());
    }
    if (config.getAuthExceptionRetryIntervalMs()
        < 0) { // Since 0 is a valid option and the attribute is initialized to -1.
      config.setAuthExceptionRetryIntervalMs(groupConfig.getAuthExceptionRetryIntervalMs());
    }
    if (config.isRestartAfterAuthExceptions() == null) {
      config.setRestartAfterAuthExceptions(groupConfig.isRestartAfterAuthExceptions());
    }
    if (config.getMaxPollIntervalMs() <= 0) {
      config.setMaxPollIntervalMs(groupConfig.getMaxPollIntervalMs());
    }
    if (config.getIdleBetweenPollsMs() <= 0) {
      config.setIdleBetweenPollsMs(groupConfig.getIdleBetweenPollsMs());
    }
    if (config.getSessionTimeoutMs() <= 0) {
      config.setSessionTimeoutMs(groupConfig.getSessionTimeoutMs());
    }
    if (config.getHeartbeatIntervalMs() <= 0) {
      config.setHeartbeatIntervalMs(groupConfig.getHeartbeatIntervalMs());
    }
    if (config.isAutoCommit() == null) {
      config.setAutoCommit(groupConfig.isAutoCommit());
    }
    if (config.getAutoCommitIntervalMs() <= 0) {
      config.setAutoCommitIntervalMs(groupConfig.getAutoCommitIntervalMs());
    }
    if (!StringUtils.hasText(config.getAutoOffsetReset())) {
      config.setAutoOffsetReset(groupConfig.getAutoOffsetReset());
    }
    if (config.isSyncCommits() == null) {
      config.setSyncCommits(groupConfig.isSyncCommits());
    }
    if (config.getCommitRetries() <= 0) {
      config.setCommitRetries(groupConfig.getCommitRetries());
    }
    if (config.getIdleEventIntervalMs()
        < 0) { // Since 0 is a valid option and the attribute is initialized to -1.
      config.setIdleEventIntervalMs(groupConfig.getIdleEventIntervalMs());
    }
    if (config.getIdlePartitionEventIntervalMs()
        < 0) { // Since 0 is a valid option and the attribute is initialized to -1.
      config.setIdlePartitionEventIntervalMs(groupConfig.getIdlePartitionEventIntervalMs());
    }
  }

  private void validateAndProcessConfig(String id, ConsumerConfig config) {
    int maxPollIntervalMs = config.getMaxPollIntervalMs() > 0
        ? config.getMaxPollIntervalMs()
        : KAFKA_DEFAULT_MAX_POLL_INTERVAL;
    if (config.getPollTimeoutMs() > 0 && maxPollIntervalMs <= config.getPollTimeoutMs()) {
      throw new IllegalArgumentException(
          "Poll timeout should be lower than max polling interval for consumer with ID - " + id);
    }
    int sessionTimeoutMs = config.getSessionTimeoutMs() > 0
        ? config.getSessionTimeoutMs()
        : KAFKA_DEFAULT_SESSION_TIMEOUT_MS;
    if (config.getHeartbeatIntervalMs() > 0
        && sessionTimeoutMs <= config.getHeartbeatIntervalMs()) {
      throw new IllegalArgumentException(
          "Heartbeat interval should be lower than session timeout (usually 1/3 of of sesson timeout) "
              + "for consumer with ID - " + id);
    }
    if (StringUtils.hasText(config.getAutoOffsetReset()) && !allowedAutoOffsetResets.contains(
        config.getAutoOffsetReset())) {
      throw new IllegalArgumentException(
          "Invalid auto offset reset for consumer with ID - " + id + ". Valid options are - "
              + allowedAutoOffsetResets);
    }

    if (config.isAutoStart() == null) {
      config.setAutoStart(DEFAULT_AUTO_START);
    }
    if (!StringUtils.hasText(config.getPartitionAssignmentStrategy())) {
      config.setPartitionAssignmentStrategy(DEFAULT_PARTITION_STRATEGY_CLASS_NAME);
    }
    if (config.getErrorMaxRetrys() < 0) {
      config.setErrorMaxRetrys(DEFAULT_ERROR_MAX_RETRYS);
    }
    if (config.getErrorRetryDelayMs() < 0) {
      config.setErrorRetryDelayMs(DEFAULT_ERROR_RETRY_DELAY_MS);
    }
    if (config.getAuthExceptionRetryIntervalMs() < 0) {
      config.setAuthExceptionRetryIntervalMs(DEFAULT_AUTH_EXP_RETRY_INTERVAL_MS);
    }
    if (config.isRestartAfterAuthExceptions() == null) {
      config.setRestartAfterAuthExceptions(DEFAULT_RESTART_AFTER_AUTH_EXP);
    }
    if (config.isAutoCommit() == null) {
      config.setAutoCommit(DEFAULT_AUTO_COMMIT);
    }
    if (config.isSyncCommits() == null) {
      config.setSyncCommits(DEFAULT_SYNC_COMMITS);
    }
    if (config.getIdleEventIntervalMs() < 0) {
      config.setIdleEventIntervalMs(DEFAULT_IDLE_EVENT_INTERVAL_MS);
    }
    if (config.getIdlePartitionEventIntervalMs() < 0) {
      config.setIdlePartitionEventIntervalMs(DEFAULT_IDLE_PARTITION_EVENT_INTERVAL_MS);
    }
  }

  private void mergeConsumerGroupSeekOptionsWithConsumer(ConsumerGroup consumerGroup,
      Consumer consumer) {
    SeekOptions consumerGroupSO = consumerGroup.getSeekOptions();
    SeekOptions consumerSO = consumer.getSeekOptions();

    if (!StringUtils.hasText(consumerSO.getSeekTo())) {
      consumerSO.setSeekTo(consumerGroupSO.getSeekTo());
    }
    if (!StringUtils.hasText(consumerSO.getSeekTime())) {
      consumerSO.setSeekTime(consumerGroupSO.getSeekTime());
    }
    if (!StringUtils.hasText(consumerSO.getSeekCutoff())) {
      consumerSO.setSeekCutoff(consumerGroupSO.getSeekCutoff());
    }
  }

  private void validateAndProcessSeekOptions(String id, SeekOptions options) {
    if (!StringUtils.hasText(options.getSeekTo())) {
      return; // Seeking is not configured, so simply returning without validation.
    }

    options.setSeekTo(options.getSeekTo().toLowerCase());
    if (!ALLOWED_SEEK_TOS.contains(options.getSeekTo())) {
      throw new IllegalArgumentException(
          "Invalid seek-to for the consumer with id - " + id + ". Valid seek-to are - "
              + ALLOWED_SEEK_TOS);
    }

    if (SEEK_TO_TIMESTAMP.equals(options.getSeekTo())) {
      options.originalRelativeSeekTime = null;
      options.absoluteSeekTime = null;
      if (!StringUtils.hasText(options.getSeekTime())) {
        throw new IllegalArgumentException(
            "Seek-time is mandatory when seek-to is 'timestamp' for the consumer with id - " + id);
      } else {
        try {
          options.absoluteSeekTime =
              ZonedDateTime.parse(options.getSeekTime(), SEEK_FORMATTER).toEpochSecond() * 1000;
        } catch (DateTimeParseException dtpe) {
          try {
            options.originalRelativeSeekTime = Integer.parseInt(options.getSeekTime());
          } catch (NumberFormatException nfe) {
            throw new IllegalArgumentException("Invalid seek-time for the consumer with id - " + id
                + ". Seek-time must be in number(of seconds) or in the time format(UTC) - "
                + SEEK_TIME_FORMAT);
          }
        }
      }
    }

    options.originalRelativeSeekCutoff = null;
    options.absoluteSeekCutoff = null;
    if (!StringUtils.hasText(options.getSeekCutoff())) {
      options.originalRelativeSeekCutoff = DEFAULT_SO_SEEK_CUTOFF;
    } else {
      try {
        options.originalRelativeSeekCutoff = Integer.parseInt(options.getSeekCutoff());
        if (options.getOriginalRelativeSeekCutoff() <= 0) {
          throw new IllegalArgumentException(
              "Seek-cutoff should be greater than 0 for the consumer with id - " + id);
        }
      } catch (NumberFormatException nfe) {
        try {
          long seekCutoff =
              ZonedDateTime.parse(options.getSeekCutoff(), SEEK_FORMATTER).toEpochSecond();
          if (seekCutoff <= ZonedDateTime.now().toEpochSecond()) {
            throw new IllegalArgumentException(
                "Seek-cutoff should be after current time for the consumer with id - " + id);
          }
          options.absoluteSeekCutoff = seekCutoff * 1000;
        } catch (DateTimeParseException dtpe) {
          throw new IllegalArgumentException("Invalid seek-cutoff for the consumer with id - " + id
              + ". Seek-cutoff must be in number(of seconds) or in the time format(UTC) - "
              + SEEK_TIME_FORMAT);
        }
      }
    }
  }

  private void validateAndBuildChildConfigs(Map<String, KafkaConfigNode> idConfigNodeMap) {
    List<KafkaConfigNode> rootConfigNodes = new ArrayList<>();
    for (KafkaServerConfig destination : destinations) {
      if (StringUtils.hasText(destination.getParentId())) {
        validateAndAddConfigNode(idConfigNodeMap, destination, new ArrayList<>());
      } else {
        rootConfigNodes.add(idConfigNodeMap.get(destination.getId()));
      }
    }

    for (KafkaConfigNode rootConfigNode : rootConfigNodes) {
      for (String child : rootConfigNode.getChilds()) {
        mergeAndValidateChildConfig(idConfigNodeMap, idConfigNodeMap.get(child));
      }
    }
  }

  private void validateAndAddConfigNode(Map<String, KafkaConfigNode> idConfigNodeMap,
      KafkaServerConfig config, List<String> members) {
    if (members.contains(config.getId())) {
      members.add(config.getId());
      throw new IllegalArgumentException(
          "Circular reference on parent ids for - " + config.getId() + " " + members);
    }
    KafkaConfigNode configNode = idConfigNodeMap.get(config.getId());
    if (!StringUtils.hasText(config.getParentId()) || configNode.isProcessed()) {
      return;
    }
    if (config.getId().equals(config.getParentId())) {
      throw new IllegalArgumentException("ID and parent ID cannot be same - " + config.getId());
    }
    KafkaConfigNode parentConfigNode = idConfigNodeMap.get(config.getParentId());
    if (parentConfigNode == null) {
      throw new IllegalArgumentException("Invalid parent ID for - " + config.getId());
    }

    members.add(config.getId());
    configNode.setProcessed(true);
    parentConfigNode.getChilds().add(config.getId());
    validateAndAddConfigNode(idConfigNodeMap, parentConfigNode.getValue(), members);
  }

  private void mergeAndValidateChildConfig(Map<String, KafkaConfigNode> idConfigNodeMap,
      KafkaConfigNode childNode) {
    KafkaServerConfig parent = idConfigNodeMap.get(childNode.getValue().getParentId()).getValue();
    KafkaServerConfig child = childNode.getValue();

    if (!StringUtils.hasText(child.getType())) {
      child.setType(parent.getType());
    }
    if (!StringUtils.hasText(child.getBootstrapServer())) {
      child.setBootstrapServer(parent.getBootstrapServer());
    }
    if (child.getRequestTimeoutMs() == null) {
      child.setRequestTimeoutMs(parent.getRequestTimeoutMs());
    }
    if (child.getConnectionMaxIdleMs() == null) {
      child.setConnectionMaxIdleMs(parent.getConnectionMaxIdleMs());
    }

    mergeChildAuthConfig(parent.getAuth(), child.getAuth());
    mergeChildProducerConfig(parent.getProducer(), child.getProducer());
    if (!parent.getConsumerGroups().isEmpty()) {
      KafkaServerConfig temp =
          JSONParserUtil.parseJSONToObject(JSONParserUtil.convertToJSON(parent),
              KafkaServerConfig.class);
      child.getConsumerGroups().addAll(temp.getConsumerGroups());
    }

    validateAndProcessDestination(child);

    for (String grandChild : childNode.getChilds()) {
      mergeAndValidateChildConfig(idConfigNodeMap, idConfigNodeMap.get(grandChild));
    }

  }

  private void mergeChildAuthConfig(AWSAuthConfig parent, AWSAuthConfig child) {
    if (!StringUtils.hasText(child.getRegion())) {
      child.setRegion(parent.getRegion());
    }
    if (!StringUtils.hasText(child.getSaslLoginCallbackHandlerClassName())) {
      child.setSaslLoginCallbackHandlerClassName(parent.getSaslLoginCallbackHandlerClassName());
    }
  }

  private void mergeChildProducerConfig(Producer parent, Producer child) {
    if (!StringUtils.hasText(child.getTopic())) {
      child.setTopic(parent.getTopic());
    }
    if (child.getDeliveryTimeoutMs() == null) {
      child.setDeliveryTimeoutMs(parent.getDeliveryTimeoutMs());
    }
    if (child.isDisableBatch() == null) {
      child.setDisableBatch(parent.isDisableBatch());
    }
    if (child.getBatchSize() == null) {
      child.setBatchSize(parent.getBatchSize());
    }
    if (child.getLingerMs() == null) {
      child.setLingerMs(parent.getLingerMs());
    }
    if (!StringUtils.hasText(child.getCompressionType())) {
      child.setCompressionType(parent.getCompressionType());
    }
    if (!StringUtils.hasText(child.getStatusListener())) {
      child.setStatusListener(parent.getStatusListener());
    }
  }


  public static class FailoverPublisher {
    private boolean synchronousErrorResponse;
    private boolean useForkJoinThread;
    private int stateMapMonitorFrequencyMs;

    public boolean isSynchronousErrorResponse() {
      return synchronousErrorResponse;
    }

    public void setSynchronousErrorResponse(boolean synchronousErrorResponse) {
      this.synchronousErrorResponse = synchronousErrorResponse;
    }

    public boolean isUseForkJoinThread() {
      return useForkJoinThread;
    }

    public void setUseForkJoinThread(boolean useForkJoinThread) {
      this.useForkJoinThread = useForkJoinThread;
    }

    public int getStateMapMonitorFrequencyMs() {
      return stateMapMonitorFrequencyMs;
    }

    public void setStateMapMonitorFrequencyMs(int stateMapMonitorFrequencyMs) {
      this.stateMapMonitorFrequencyMs = stateMapMonitorFrequencyMs;
    }
  }


  public static class ContainerMonitor {
    private int delayStartMs;
    private int frequencyMs;
    private int sleepMs;

    public int getDelayStartMs() {
      return delayStartMs;
    }

    public void setDelayStartMs(int delayStartMs) {
      this.delayStartMs = delayStartMs;
    }

    public int getFrequencyMs() {
      return frequencyMs;
    }

    public void setFrequencyMs(int frequencyMs) {
      this.frequencyMs = frequencyMs;
    }

    public int getSleepMs() {
      return sleepMs;
    }

    public void setSleepMs(int sleepMs) {
      this.sleepMs = sleepMs;
    }
  }


  public static class KafkaServerConfig {

    private final AWSAuthConfig auth = new AWSAuthConfig();
    private final Producer producer = new Producer();
    private final List<ConsumerGroup> consumerGroups = new ArrayList<ConsumerGroup>();
    private String id;
    private String parentId;
    private String type;
    private String bootstrapServer;
    private Integer requestTimeoutMs;
    private Long connectionMaxIdleMs;

    public String getId() {
      return id;
    }

    public void setId(String id) {
      this.id = id;
    }

    public String getParentId() {
      return parentId;
    }

    public void setParentId(String parentId) {
      this.parentId = parentId;
    }

    public String getType() {
      return type;
    }

    public void setType(String type) {
      this.type = type;
    }

    public String getBootstrapServer() {
      return bootstrapServer;
    }

    public void setBootstrapServer(String bootstrapServer) {
      this.bootstrapServer = bootstrapServer;
    }

    public Integer getRequestTimeoutMs() {
      return requestTimeoutMs;
    }

    public void setRequestTimeoutMs(Integer requestTimeoutMs) {
      this.requestTimeoutMs = requestTimeoutMs;
    }

    public Long getConnectionMaxIdleMs() {
      return connectionMaxIdleMs;
    }

    public void setConnectionMaxIdleMs(Long connectionMaxIdleMs) {
      this.connectionMaxIdleMs = connectionMaxIdleMs;
    }

    public AWSAuthConfig getAuth() {
      return auth;
    }

    public Producer getProducer() {
      return producer;
    }

    public List<ConsumerGroup> getConsumerGroups() {
      return consumerGroups;
    }
  }


  public static class AWSAuthConfig {

    private String region;
    private String saslLoginCallbackHandlerClassName; //  destinations[*].auth from destinations[*]

    public String getRegion() {
      return region;
    }

    public void setRegion(String region) {
      this.region = region;
    }

    public String getSaslLoginCallbackHandlerClassName() {
      return saslLoginCallbackHandlerClassName;
    }

    public void setSaslLoginCallbackHandlerClassName(String saslLoginCallbackHandlerClassName) {
      this.saslLoginCallbackHandlerClassName = saslLoginCallbackHandlerClassName;
    }
  }


  public static class Producer {

    private String topic; //  destinations[*].producer
    private Integer deliveryTimeoutMs; // destinations[*].producer
    private Boolean disableBatch;
    private Integer batchSize;
    private Long lingerMs;  //destinations[*].producer
    private String compressionType;
    private String statusListener;

    public String getTopic() {
      return topic;
    }

    public void setTopic(String topic) {
      this.topic = topic;
    }

    public Integer getDeliveryTimeoutMs() {
      return deliveryTimeoutMs;
    }

    public void setDeliveryTimeoutMs(Integer deliveryTimeoutMs) {
      this.deliveryTimeoutMs = deliveryTimeoutMs;
    }

    public Boolean isDisableBatch() {
      return disableBatch;
    }

    public void setDisableBatch(Boolean disableBatch) {
      this.disableBatch = disableBatch;
    }

    public Integer getBatchSize() {
      return batchSize;
    }

    public void setBatchSize(Integer batchSize) {
      this.batchSize = batchSize;
    }

    public Long getLingerMs() {
      return lingerMs;
    }

    public void setLingerMs(Long lingerMs) {
      this.lingerMs = lingerMs;
    }

    public String getCompressionType() {
      return compressionType;
    }

    public void setCompressionType(String compressionType) {
      this.compressionType = compressionType;
    }

    public String getStatusListener() {
      return statusListener;
    }

    public void setStatusListener(String statusListener) {
      this.statusListener = statusListener;
    }
  }


  public static class ConsumerGroup {

    private final ConsumerConfig config = new ConsumerConfig();
    private final SeekOptions seekOptions = new SeekOptions();
    private final List<Consumer> consumers = new ArrayList<Consumer>();
    private String groupId;
    private String listenerId;

    public String getGroupId() {
      return groupId;
    }

    public void setGroupId(String groupId) {
      this.groupId = groupId;
    }

    public String getListenerId() {
      return listenerId;
    }

    public void setListenerId(String listenerId) {
      this.listenerId = listenerId;
    }

    public ConsumerConfig getConfig() {
      return config;
    }

    public SeekOptions getSeekOptions() {
      return seekOptions;
    }

    public List<Consumer> getConsumers() {
      return consumers;
    }
  }


  public static class Consumer {

    private final List<String> topics = new ArrayList<String>();
    private final ConsumerConfig config = new ConsumerConfig();
    private final SeekOptions seekOptions = new SeekOptions();
    private String id;
    private String groupId;
    private String listenerId;

    public String getId() {
      return id;
    }

    public void setId(String id) {
      this.id = id;
    }

    public String getGroupId() {
      return groupId;
    }

    public void setGroupId(String groupId) {
      this.groupId = groupId;
    }

    public String getListenerId() {
      return listenerId;
    }

    public void setListenerId(String listenerId) {
      this.listenerId = listenerId;
    }

    public List<String> getTopics() {
      return topics;
    }

    public ConsumerConfig getConfig() {
      return config;
    }

    public SeekOptions getSeekOptions() {
      return seekOptions;
    }
  }


  public static class ConsumerConfig {

    private int concurrency;
    private int maxPollRecords;
    private int pollTimeoutMs;
    private int shutdownTimeoutMs;
    private Boolean autoStart;
    private String partitionAssignmentStrategy;
    private String rebalanceListener;
    private String errorHandler;
    private int errorMaxRetrys;
    private int errorRetryDelayMs;
    // Setting 0 will disable the retry, that is why we have to initialize with -1.
    private int authExceptionRetryIntervalMs = -1;
    private Boolean restartAfterAuthExceptions;
    private int maxPollIntervalMs;
    private int idleBetweenPollsMs;
    private int sessionTimeoutMs;
    private int heartbeatIntervalMs;
    private Boolean autoCommit;
    private int autoCommitIntervalMs;
    private String autoOffsetReset;
    private Boolean syncCommits;
    private int commitRetries;
    // Setting 0 will disable idle event, that is why we have to initialize with -1.
    private long idleEventIntervalMs = -1;
    // Setting 0 will disable idle partition event, that is why we have to initialize with -1.
    private long idlePartitionEventIntervalMs = -1;

    public int getConcurrency() {
      return concurrency;
    }

    public void setConcurrency(int concurrency) {
      this.concurrency = concurrency;
    }

    public int getMaxPollRecords() {
      return maxPollRecords;
    }

    public void setMaxPollRecords(int maxPollRecords) {
      this.maxPollRecords = maxPollRecords;
    }

    public int getPollTimeoutMs() {
      return pollTimeoutMs;
    }

    public void setPollTimeoutMs(int pollTimeoutMs) {
      this.pollTimeoutMs = pollTimeoutMs;
    }

    public int getShutdownTimeoutMs() {
      return shutdownTimeoutMs;
    }

    public void setShutdownTimeoutMs(int shutdownTimeoutMs) {
      this.shutdownTimeoutMs = shutdownTimeoutMs;
    }

    public Boolean isAutoStart() {
      return autoStart;
    }

    public void setAutoStart(Boolean autoStart) {
      this.autoStart = autoStart;
    }

    public String getPartitionAssignmentStrategy() {
      return partitionAssignmentStrategy;
    }

    public void setPartitionAssignmentStrategy(String partitionAssignmentStrategy) {
      this.partitionAssignmentStrategy = partitionAssignmentStrategy;
    }

    public String getRebalanceListener() {
      return rebalanceListener;
    }

    public void setRebalanceListener(String rebalanceListener) {
      this.rebalanceListener = rebalanceListener;
    }

    public String getErrorHandler() {
      return errorHandler;
    }

    public void setErrorHandler(String errorHandler) {
      this.errorHandler = errorHandler;
    }

    public int getErrorMaxRetrys() {
      return errorMaxRetrys;
    }

    public void setErrorMaxRetrys(int errorMaxRetrys) {
      this.errorMaxRetrys = errorMaxRetrys;
    }

    public int getErrorRetryDelayMs() {
      return errorRetryDelayMs;
    }

    public void setErrorRetryDelayMs(int errorRetryDelayMs) {
      this.errorRetryDelayMs = errorRetryDelayMs;
    }

    public int getAuthExceptionRetryIntervalMs() {
      return authExceptionRetryIntervalMs;
    }

    public void setAuthExceptionRetryIntervalMs(int authExceptionRetryIntervalMs) {
      this.authExceptionRetryIntervalMs = authExceptionRetryIntervalMs;
    }

    public Boolean isRestartAfterAuthExceptions() {
      return restartAfterAuthExceptions;
    }

    public void setRestartAfterAuthExceptions(Boolean restartAfterAuthExceptions) {
      this.restartAfterAuthExceptions = restartAfterAuthExceptions;
    }

    public int getMaxPollIntervalMs() {
      return maxPollIntervalMs;
    }

    public void setMaxPollIntervalMs(int maxPollIntervalMs) {
      this.maxPollIntervalMs = maxPollIntervalMs;
    }

    public int getIdleBetweenPollsMs() {
      return idleBetweenPollsMs;
    }

    public void setIdleBetweenPollsMs(int idleBetweenPollsMs) {
      this.idleBetweenPollsMs = idleBetweenPollsMs;
    }

    public int getSessionTimeoutMs() {
      return sessionTimeoutMs;
    }

    public void setSessionTimeoutMs(int sessionTimeoutMs) {
      this.sessionTimeoutMs = sessionTimeoutMs;
    }

    public int getHeartbeatIntervalMs() {
      return heartbeatIntervalMs;
    }

    public void setHeartbeatIntervalMs(int heartbeatIntervalMs) {
      this.heartbeatIntervalMs = heartbeatIntervalMs;
    }

    public Boolean isAutoCommit() {
      return autoCommit;
    }

    public void setAutoCommit(Boolean autoCommit) {
      this.autoCommit = autoCommit;
    }

    public int getAutoCommitIntervalMs() {
      return autoCommitIntervalMs;
    }

    public void setAutoCommitIntervalMs(int autoCommitIntervalMs) {
      this.autoCommitIntervalMs = autoCommitIntervalMs;
    }

    public String getAutoOffsetReset() {
      return autoOffsetReset;
    }

    public void setAutoOffsetReset(String autoOffsetReset) {
      this.autoOffsetReset = autoOffsetReset;
    }

    public Boolean isSyncCommits() {
      return syncCommits;
    }

    public void setSyncCommits(Boolean syncCommits) {
      this.syncCommits = syncCommits;
    }

    public int getCommitRetries() {
      return commitRetries;
    }

    public void setCommitRetries(int commitRetries) {
      this.commitRetries = commitRetries;
    }

    public long getIdleEventIntervalMs() {
      return idleEventIntervalMs;
    }

    public void setIdleEventIntervalMs(long idleEventIntervalMs) {
      this.idleEventIntervalMs = idleEventIntervalMs;
    }

    public long getIdlePartitionEventIntervalMs() {
      return idlePartitionEventIntervalMs;
    }

    public void setIdlePartitionEventIntervalMs(long idlePartitionEventIntervalMs) {
      this.idlePartitionEventIntervalMs = idlePartitionEventIntervalMs;
    }
  }


  public static class SeekOptions {
    private String seekTo;
    private String seekTime;
    private String seekCutoff;
    private Integer originalRelativeSeekTime;
    private Integer originalRelativeSeekCutoff;
    private Long absoluteSeekTime;
    private Long absoluteSeekCutoff;

    public String getSeekTo() {
      return seekTo;
    }

    public void setSeekTo(String seekTo) {
      this.seekTo = seekTo;
    }

    public String getSeekTime() {
      return seekTime;
    }

    public void setSeekTime(String seekTime) {
      this.seekTime = seekTime;
    }

    public String getSeekCutoff() {
      return seekCutoff;
    }

    public void setSeekCutoff(String seekCutoff) {
      this.seekCutoff = seekCutoff;
    }

    public Integer getOriginalRelativeSeekTime() {
      return originalRelativeSeekTime;
    }

    public Integer getOriginalRelativeSeekCutoff() {
      return originalRelativeSeekCutoff;
    }

    public Long getAbsoluteSeekTime() {
      return absoluteSeekTime;
    }

    public Long getAbsoluteSeekCutoff() {
      return absoluteSeekCutoff;
    }
  }


  private class KafkaConfigNode {

    private final KafkaServerConfig value;
    private final List<String> childs = new ArrayList<>();

    private boolean isProcessed;

    KafkaConfigNode(KafkaServerConfig value) {
      this.value = value;
    }

    List<String> getChilds() {
      return childs;
    }

    boolean isProcessed() {
      return isProcessed;
    }

    void setProcessed(boolean isProcessed) {
      this.isProcessed = isProcessed;
    }

    KafkaServerConfig getValue() {
      return value;
    }
  }
}
