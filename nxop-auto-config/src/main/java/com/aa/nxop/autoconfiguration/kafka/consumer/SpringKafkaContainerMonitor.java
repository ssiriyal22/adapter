package com.aa.nxop.autoconfiguration.kafka.consumer;

import java.util.HashSet;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.MessageListenerContainer;

import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.ContainerMonitor;
import com.aa.nxop.autoconfiguration.kafka.KafkaUtil;

/**
 * A monitor class to monitor and restart stopped Spring Kafka containers.
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

final class SpringKafkaContainerMonitor {
	
	private static final Logger LOG = LoggerFactory.getLogger(SpringKafkaContainerMonitor.class);
	
	private static final String TIMER_NAME = "spring-kafka-container-monitor";
	private static final AtomicInteger sequence = new AtomicInteger();

	private final ContainerMonitor config;
	private Timer timer;
	private Thread timerThread = null;
	private boolean timerStarted = false;	
	private boolean sleeping = false;
	
	private ConcurrentHashMap<String, SpringKafkaContainer> containerMap = new ConcurrentHashMap<>();	
	
	SpringKafkaContainerMonitor(ContainerMonitor config) {
		this.config = config;
	}
	
	synchronized void startMonitor() {
		if(timer == null) {
			timerStarted = true;			
			timer = new Timer(TIMER_NAME + "-" + sequence.incrementAndGet(), true);
			timer.schedule(new ContainerStateTimerTask(), config.getDelayStartMs(), config.getFrequencyMs());
		}
	}
	
	void stopMonitor() {
		timerStarted = false;
		if(timer != null) {
			synchronized (containerMap) {
				containerMap.clear();
			}
			timer.cancel();			
			if(timerThread != null && sleeping) {
				sleeping = false;
				timerThread.interrupt();				
			}
			timer = null;
		}
	}
	
	void addContainer(String destinationId, String consumerId, MessageListenerContainer container) {
		String key = KafkaUtil.buildKey(destinationId,  consumerId);
		synchronized (containerMap) {
			if(containerMap.get(key) == null) {
				containerMap.put(key, new SpringKafkaContainer(destinationId, consumerId, container));
			}
		}
	}
	
	void removeContainer(String destinationId, String consumerId) {
		String key = KafkaUtil.buildKey(destinationId,  consumerId);
		synchronized (containerMap) {
			containerMap.remove(key);
		}
	}
	
	private class ContainerStateTimerTask extends TimerTask {
		
		@Override
		public void run() {
			if(timerStarted) {
				timerThread = Thread.currentThread();
				Set<String> keys = null;
				synchronized (containerMap) {
					keys = new HashSet<String>(containerMap.keySet());
				}
				if(keys != null) {
					for(String key : keys) {
						if(timerStarted) {
							LOG.debug("Processing container - {}", key);
							SpringKafkaContainer container = null;
							synchronized (containerMap) {
								container = containerMap.get(key);
							}
							if(container != null) {
								if(restartContainer(container)) {
									synchronized (containerMap) {
										containerMap.remove(key);
									}
								}
							} else {
								LOG.debug("No container found in the map for key - {}", key);
							}
						}
					}
				}
			}
		}

		private boolean restartContainer(SpringKafkaContainer container) {
			try {
				LOG.debug("Stopping the container (destinationId - {}, consumerId - {})", 
						  container.getDestinationId(), container.getConsumerId());
				container.getContainer().stop();
			} catch (Exception e) {
				LOG.error("Unexpected error while stopping the container (destinationId - {}, consumerId - {})", 
						  container.getDestinationId(), container.getConsumerId(), e);
				return false;
			}
			
			sleeping = true;
			try {
				Thread.sleep(config.getSleepMs());
			} catch (InterruptedException e) {
				LOG.debug("InterruptedException while sleeping for container (destinationId - {}, consumerId - {})", 
						  container.getDestinationId(), container.getConsumerId());
				Thread.currentThread().interrupt();
				return false;
			} finally {
				sleeping = false;
			}
			
			try {
				LOG.debug("Staring the container (destinationId - {}, consumerId - {})", 
						  container.getDestinationId(), container.getConsumerId());
				container.getContainer().start();
			} catch (Exception e) {
				LOG.error("Unexpected error while starting the container (destinationId - {}, consumerId - {})", 
						  container.getDestinationId(), container.getConsumerId(), e);
				return false;
			}
			LOG.info("Sucessfully restarted container (destinationId - {}, consumerId - {})", 
					 container.getDestinationId(), container.getConsumerId());
			
			return true;
		}
	}
	
	private class SpringKafkaContainer {
		private final String destinationId;
		private final String consumerId;
		private final MessageListenerContainer container;
		
		SpringKafkaContainer(String destinationId, String consumerId, MessageListenerContainer container) {
			this.destinationId = destinationId;
			this.consumerId = consumerId;
			this.container = container;
		}

		public String getDestinationId() {
			return destinationId;
		}

		public String getConsumerId() {
			return consumerId;
		}

		public MessageListenerContainer getContainer() {
			return container;
		}
	}
}