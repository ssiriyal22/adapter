package com.aa.nxop.autoconfiguration.actuator;

import org.springframework.boot.actuate.audit.AuditEventRepository;
import org.springframework.boot.actuate.audit.AuditEventsEndpoint;
import org.springframework.boot.actuate.audit.InMemoryAuditEventRepository;
import org.springframework.boot.actuate.autoconfigure.endpoint.condition.ConditionalOnAvailableEndpoint;
import org.springframework.boot.actuate.info.Info;
import org.springframework.boot.actuate.info.InfoEndpoint;
import org.springframework.boot.actuate.web.exchanges.HttpExchangeRepository;
import org.springframework.boot.actuate.web.exchanges.HttpExchangesEndpoint;
import org.springframework.boot.actuate.web.exchanges.InMemoryHttpExchangeRepository;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * ActuatorAutoConfiguration.
 * 
 * @author 977437
 * @version 1.1
 * @since 09/21/2025
 */
@AutoConfiguration 
@EnableConfigurationProperties(ActuatorProperties.class)
public class ActuatorAutoConfiguration {
	
	@Bean
	@ConditionalOnClass(InMemoryHttpExchangeRepository.class)
	@ConditionalOnAvailableEndpoint(endpoint = HttpExchangesEndpoint.class)
	@ConditionalOnProperty(prefix = "nxop.actuator.http-exchanges", name = "enabled", havingValue = "true")
	public HttpExchangeRepository httpExchangeRepository(ActuatorProperties properties) {
		InMemoryHttpExchangeRepository respository = new InMemoryHttpExchangeRepository();
		respository.setCapacity(properties.getHttpExchanges().getCapacity());
		return respository;
	}

	@Bean
	@ConditionalOnClass(InMemoryAuditEventRepository.class)
	@ConditionalOnAvailableEndpoint(endpoint = AuditEventsEndpoint.class)
	@ConditionalOnProperty(prefix = "nxop.actuator.audit-events", name = "enabled", havingValue = "true")
	public AuditEventRepository auditEventRepository(ActuatorProperties properties) {
		return new InMemoryAuditEventRepository(properties.getAuditEvents().getCapacity());
	}
	
	@Bean
	@ConditionalOnClass(Info.class)
	@ConditionalOnAvailableEndpoint(endpoint = InfoEndpoint.class)
	public ModelInfoContributor modelInfoContributor(ActuatorProperties properties) {
		return new ModelInfoContributor(properties.getModelInfo());
	}
	
	@Bean
	public ActuatorSanitizer actuatorSanitizer(ActuatorProperties properties) {
		return new ActuatorSanitizer(properties);
	}
}