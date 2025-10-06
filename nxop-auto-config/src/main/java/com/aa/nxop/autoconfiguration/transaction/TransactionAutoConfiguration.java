package com.aa.nxop.autoconfiguration.transaction;

import jakarta.servlet.Filter;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.context.annotation.Bean;

/**
 * TransactionAutoConfiguration.
 * 
 * @author 976571
 * @version 1.0
 * @since 09/11/2025
 */

@AutoConfiguration
@ConditionalOnClass(Filter.class)
public class TransactionAutoConfiguration {
	
	@Bean
	public TransactionFilter transactionFilter() {
		return new TransactionFilter();
	}
}