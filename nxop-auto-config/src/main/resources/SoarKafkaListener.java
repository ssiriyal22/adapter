package com.aa.aot.annotation;

import com.aa.aot.ot.soar.kafka.manager.listener.SoarKafkaOffsetResetListener;
import com.aa.aot.ot.soar.kafka.manager.listener.SoarKafkaRebalanceListener;
import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Repeatable;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import javax.security.auth.callback.CallbackHandler;
import org.apache.avro.generic.IndexedRecord;
import org.springframework.kafka.annotation.KafkaListener;

/**
 * This is based on the annotation {@link KafkaListener}.
 * 
 * @author 976571
 *
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Repeatable(SoarKafkaListeners.class)
public @interface SoarKafkaListener {

	String name() default "";

	String groupId() default "";

	String[] topics() default {};

	String containerFactory() default "";

	/**
	 * must reference a bean of type
	 * {@link com.aa.aot.ot.soar.kafka.manager.group.SoarKafkaAwsOauthGroup
	 * SoarKafkaAwsOauthGroup}
	 */
	String awsOauthFactory() default "";

	String bootstrapServer() default "";

	Class<? extends IndexedRecord>[] payloadClass() default {};

	String payloadClassExpression() default "";

	Class<? extends CallbackHandler>[] loginCallbackHandlerClass() default {};

	String loginCallbackHandlerClassExpression() default "";

	Class<? extends CallbackHandler>[] loginCallbackHandlerClassSwitch() default {};

	String loginCallbackHandlerClassSwitchExpression() default "";

	/**
	 * this can contain at most one value; an exception will be thrown if more than
	 * one is defined
	 */
	boolean[] autoStartup() default {};

	String autoStartupExpression() default "";

	int consumerConcurrency() default -1;

	String consumerConcurrencyExpression() default "";

	int readerConcurrency() default -1;

	String readerConcurrencyExpression() default "";

	/**
	 * this can contain at most one value; an exception will be thrown if more than
	 * one is defined
	 */
	boolean[] schemaRegistry() default {};

	String schemaRegistryExpression() default "";

	int lagThreshold() default -1;

	String lagThresholdExpression() default "";

	Class<? extends SoarKafkaRebalanceListener>[] rebalanceListenerClass() default {};

	String rebalanceListenerClassExpression() default "";

	Class<? extends SoarKafkaOffsetResetListener>[] offsetResetListenerClass() default {};

	String offsetResetListenerClassExpression() default "";
}