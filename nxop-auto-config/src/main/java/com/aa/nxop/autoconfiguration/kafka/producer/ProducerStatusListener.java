package com.aa.nxop.autoconfiguration.kafka.producer;

/**
 * Implement this interface to have custom listener to publish status
 * 
 * @author 976571
 * @version 1.1
 * @since 09/21/2025
 */
public interface ProducerStatusListener {

	/**
	 * Called on successful publish
	 * 
	 * @param status {@link PublishStatus}
	 */
	void onSuccess(PublishStatus status) ;
	
	/**
	 * Called on error in publish
	 * 
	 * @param status {@link PublishStatus}
	 * @param e
	 * @return true if error is handled and no need to be passed on
	 */
	boolean onError(PublishStatus status, Exception e);
}