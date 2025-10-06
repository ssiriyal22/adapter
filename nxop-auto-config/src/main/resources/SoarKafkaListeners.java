package com.aa.aot.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Container annotation that aggregates several {@link SoarKafkaListener}
 * annotations.
 * <p>
 * Can be used natively, declaring several nested {@link SoarKafkaListener}
 * annotations. Can also be used in conjunction with Java 8's support for
 * repeatable annotations, where {@link SoarKafkaListener} can simply be
 * declared several times on the same method (or class), implicitly generating
 * this container annotation.
 *
 * @see SoarKafkaListener
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface SoarKafkaListeners {

	SoarKafkaListener[] value();
}
