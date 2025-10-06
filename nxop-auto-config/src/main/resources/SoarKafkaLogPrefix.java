package com.aa.aot.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * This will return an object of type {@link String} or {@link StringBuilder}.
 * This is the log prefix used by the manager to help identify each individual
 * message.
 * 
 * @author 976571
 */
@Target(ElementType.PARAMETER)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface SoarKafkaLogPrefix {
}
