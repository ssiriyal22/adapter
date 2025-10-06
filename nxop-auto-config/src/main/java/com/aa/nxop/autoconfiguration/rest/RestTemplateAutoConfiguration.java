package com.aa.nxop.autoconfiguration.rest;

import com.aa.nxop.security.oidc.OIDCSAMLHandler;
import com.fasterxml.jackson.databind.Module;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fasterxml.jackson.datatype.jsr310.ser.LocalDateTimeSerializer;
import com.fasterxml.jackson.datatype.jsr310.ser.OffsetDateTimeSerializer;
import com.fasterxml.jackson.datatype.jsr310.ser.ZonedDateTimeSerializer;
import java.time.format.DateTimeFormatter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.security.oauth2.client.web.OAuth2AuthorizedClientRepository;
import org.springframework.web.client.RestTemplate;

@AutoConfiguration
@EnableConfigurationProperties(EgressConfig.class)
@ConditionalOnClass(RestTemplate.class)
public class RestTemplateAutoConfiguration {

  private static final String DATETIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS";
  private static final String DATETIME_FORMAT_WITH_ZONE = "yyyy-MM-dd'T'HH:mm:ss.SSSXXXXX";


  @Autowired(required = false)
  private OAuth2AuthorizedClientRepository clientRepository;

  @Bean
  public DefaultRestTemplate defaultRestTemplate(EgressConfig egressConfig,
      TokenRepository tokenRepository) {
    return new DefaultRestTemplate(egressConfig, tokenRepository, clientRepository);
  }

  @Bean
  public TokenRepository tokenRepository(OIDCSAMLHandler oidcSamlHandler) {
    return new TokenRepository(oidcSamlHandler);
  }

  @Bean
  public OIDCSAMLHandler oidcSamlHandler(EgressConfig egressConfig) {
    OIDCSAMLHandler oidcSamlHandler = new OIDCSAMLHandler();
    oidcSamlHandler.setConnectTimeout(egressConfig.getConnectTimeout());
    oidcSamlHandler.setReadTimeout(egressConfig.getReadTimeout());
    return oidcSamlHandler;
  }

  @Bean
  @ConditionalOnProperty(name = "nxop.rest.enable-custom-date-format", havingValue = "true")
  @SuppressWarnings("serial")
  public Module javaTimeModule() {
    JavaTimeModule module = new JavaTimeModule();
    module.addSerializer(new LocalDateTimeSerializer(DateTimeFormatter.ofPattern(DATETIME_FORMAT)));
    module.addSerializer(
        new ZonedDateTimeSerializer(DateTimeFormatter.ofPattern(DATETIME_FORMAT_WITH_ZONE)));
    module.addSerializer(new OffsetDateTimeSerializer(OffsetDateTimeSerializer.INSTANCE, null, null,
        DateTimeFormatter.ofPattern(DATETIME_FORMAT_WITH_ZONE)) {
    });
    return module;
  }
}
