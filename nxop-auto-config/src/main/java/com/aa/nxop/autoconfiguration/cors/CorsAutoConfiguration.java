package com.aa.nxop.autoconfiguration.cors;

import jakarta.servlet.Filter;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * CorsAutoConfiguration.
 * 
 * @author 976571
 * @version 1.0
 * @since 09/11/2025
 */

@AutoConfiguration
@EnableConfigurationProperties(CorsProperties.class)
@ConditionalOnClass(Filter.class)
public class CorsAutoConfiguration {
	
	@Bean
	@ConditionalOnMissingBean(CorsHelper.class)
	public CorsHelper corsHelper(CorsProperties properties) {
		return new CorsHelper(properties);
	}
	
	@Bean(name = "nxopCorsFilter")
	public CorsFilter nxopCorsFilter(CorsProperties properties, CorsHelper helper) {
		return new CorsFilter(properties, helper);
	}
}