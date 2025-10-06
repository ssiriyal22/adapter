package com.aa.aot.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.time.OffsetDateTime;

/**
 * This will return an object of type {@link OffsetDateTime}. This is the time
 * the message was read from the topic.
 * 
 * @author 976571
 */
@Target(ElementType.PARAMETER)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface SoarKafkaConsumedTime {
}
