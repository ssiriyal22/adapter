package com.aa.nxop.autoconfiguration.execution;

import java.util.HashMap;
import java.util.Map;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/**
 * This class extends from AbstractPointcutAdvisor and identify the methods with annotation
 * ExecutionTimeLogger after scanning the classes specified in the BeanNameAutoProxyCreator.
 *
 * @author 299456
 * @version 0.0.1
 */
@Aspect
public class ExecutionTimeLogAdvisor {

  private static final Map<String, Logger> loggerMap = new HashMap<String, Logger>();

  private static Logger getCachedLogger(Class<?> klass) {
    String className = klass.getName();
    Logger logger = loggerMap.get(className);
    if (logger == null) {
      logger = LoggerFactory.getLogger(className);
      loggerMap.put(className, logger);
    }
    return logger;
  }

  @Around("@annotation(ExecutionTimeLogger)")
  public Object logExecutionTime(ProceedingJoinPoint joinPoint) throws Throwable {
    long start = System.currentTimeMillis();
    try {
      return joinPoint.proceed();
    } finally {
      long executionTime = System.currentTimeMillis() - start;
      getCachedLogger(joinPoint.getSignature().getDeclaringType()).info(
          "{} method executed in {} ms", joinPoint.getSignature().getName(), executionTime);
    }
  }
}
