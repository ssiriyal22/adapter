package com.aa.nxop.autoconfiguration.kafka;

/**
 * KafkaUtil
 * 
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public final class KafkaUtil {

	private KafkaUtil() {
	}
	
	public static boolean classExists(String className) {
		try {
			Class.forName(className);
			return true;
		} catch (ClassNotFoundException e) {
		}
		return false;
	}
	
	public static String buildKey(String destinationId, String consumerId) {
		return destinationId + "-" + consumerId;
	}
}