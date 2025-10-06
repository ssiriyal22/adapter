package com.aa.nxop.autoconfiguration.execution;

import org.aspectj.lang.ProceedingJoinPoint;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.context.annotation.Bean;

/**
 * ExecutionLoggerAutoConfiguration.
 *
 * @author 299456
 * @version 0.0.1
 */
@AutoConfiguration
@ConditionalOnClass(ProceedingJoinPoint.class)
public class ExecutionLoggerAutoConfiguration {

  @Bean
  public ExecutionTimeLogAdvisor executionTimeLogAdvisor() {
    return new ExecutionTimeLogAdvisor();
  }
}
