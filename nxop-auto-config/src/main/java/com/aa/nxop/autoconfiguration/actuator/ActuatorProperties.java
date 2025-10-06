package com.aa.nxop.autoconfiguration.actuator;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

/**
 * ActuatorProperties.
 * 
 * @author 977437
 * @version 1.1
 * @since 09/21/2025
 */
@ConfigurationProperties(prefix = "nxop.actuator")
public class ActuatorProperties {
	
	private final HttpExchanges httpExchanges = new HttpExchanges();
	private final AuditEvents auditEvents = new AuditEvents();
	private final ModelInfo modelInfo = new ModelInfo();
	private final List<String> additionalKeysToSanitize = new ArrayList<>();

	/**
	 * @return the httpExchanges
	 */
	public HttpExchanges getHttpExchanges() {
		return httpExchanges;
	}

	/**
	 * @return the auditEvents
	 */
	public AuditEvents getAuditEvents() {
		return auditEvents;
	}
	
	/**
	 * @return the modelInfo
	 */
	public ModelInfo getModelInfo() {
		return modelInfo;
	}
	
	/**
	 * @return the additionalKeysToSanitize
	 */
	public List<String> getAdditionalKeysToSanitize() {
		return additionalKeysToSanitize;
	}

	public static class HttpExchanges {
		private boolean enabled;
		private int capacity = 1000;
		
		/**
		 * @return the enabled
		 */
		public boolean isEnabled() {
			return enabled;
		}

		/**
		 * @param enabled the enabled to set
		 */
		public void setEnabled(boolean enabled) {
			this.enabled = enabled;
		}

		/**
		 * @return the capacity
		 */
		public int getCapacity() {
			return capacity;
		}

		/**
		 * @param capacity the capacity to set
		 */
		public void setCapacity(int capacity) {
			this.capacity = capacity;
		}
	}
	
	public static class AuditEvents {
		private boolean enabled;
		private int capacity = 1000;
		
		/**
		 * @return the enabled
		 */
		public boolean isEnabled() {
			return enabled;
		}

		/**
		 * @param enabled the enabled to set
		 */
		public void setEnabled(boolean enabled) {
			this.enabled = enabled;
		}

		/**
		 * @return the capacity
		 */
		public int getCapacity() {
			return capacity;
		}

		/**
		 * @param capacity the capacity to set
		 */
		public void setCapacity(int capacity) {
			this.capacity = capacity;
		}
	}
	
	public static class ModelInfo {
		private boolean showAll;

		/**
		 * @return the showAll
		 */
		public boolean isShowAll() {
			return showAll;
		}

		/**
		 * @param showAll the showAll to set
		 */
		public void setShowAll(boolean showAll) {
			this.showAll = showAll;
		}
	}
}