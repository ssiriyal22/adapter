package com.aa.nxop.autoconfiguration.rest;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.CollectionUtils;
import org.springframework.util.StringUtils;

import jakarta.annotation.PostConstruct;

@ConfigurationProperties("nxop.egress")
public class EgressConfig {

	private int connectTimeout;
	private int readTimeout;
	private final List<RestConfig> rest = new ArrayList<RestConfig>();
	private final List<EndPoint> endPoints = new ArrayList<EndPoint>();
	
	private Map<String, ServiceConfig> serviceConfigMap = new HashMap<String, ServiceConfig>();
	private Map<String, Number> strictMatchingHosts = new HashMap<String, Number>();
	private Map<String, Number> patternMatchingHosts = new HashMap<String, Number>();

	
	/**
	 * @return the connectTimeout
	 */
	public int getConnectTimeout() {
		return connectTimeout;
	}

	/**
	 * @param connectTimeout the connectTimeout to set
	 */
	public void setConnectTimeout(int connectTimeout) {
		this.connectTimeout = connectTimeout;
	}

	/**
	 * @return the readTimeout
	 */
	public int getReadTimeout() {
		return readTimeout;
	}

	/**
	 * @param readTimeout the readTimeout to set
	 */
	public void setReadTimeout(int readTimeout) {
		this.readTimeout = readTimeout;
	}

	/**
	 * @return the rest
	 */
	public List<RestConfig> getRest() {
		return rest;
	}

	/**
	 * @return the endPoints
	 */
	public List<EndPoint> getEndPoints() {
		return endPoints;
	}
	
	/**
	 * @return the serviceConfigMap
	 */
	public Map<String, ServiceConfig> getServiceConfigMap() {
		return serviceConfigMap;
	}

	/**
	 * @return the strictMatchingHosts
	 */
	public Map<String, Number> getStrictMatchingHosts() {
		return strictMatchingHosts;
	}

	/**
	 * @return the patternMatchingHosts
	 */
	public Map<String, Number> getPatternMatchingHosts() {
		return patternMatchingHosts;
	}

	@PostConstruct
	public void validateAndTransform() {
		this.serviceConfigMap.clear();
		this.strictMatchingHosts.clear();
		this.patternMatchingHosts.clear();
		
		this.getEndPoints().forEach(this::validateEndpointAndTransform);
		for(int index = 0; index < this.getRest().size(); index++) {
			validateRestConfigAndTransform(this.getRest().get(index), index);
		}
		// Setting the default connect timeout as 30 seconds.
		if(connectTimeout <= 0) {
			connectTimeout = 30 * 1000;
		}
		// Setting the default read timeout as 30 seconds.
		if(readTimeout <= 0) {
			readTimeout = 30 * 1000;
		}
	}
	
	/**
	 * 
	 * @param endPoint
	 */
	private void validateEndpointAndTransform(EndPoint endPoint) {
		if(!(StringUtils.hasText(endPoint.getServiceName()) && StringUtils.hasText(endPoint.getApiEndPoint()))) {
			throw new IllegalStateException("Both service name and api end point are mandatory.");
		}
		if(serviceConfigMap.containsKey((endPoint.getServiceName()))) {
			throw new IllegalStateException("Duplicate service name - " + endPoint.getServiceName());
		}
		serviceConfigMap.put(endPoint.getServiceName(), new ServiceConfig(endPoint));
	}
	
	/**
	 * 
	 * @param rest
	 * @param index
	 */
	private void validateRestConfigAndTransform(RestConfig rest, int index) {
		if(CollectionUtils.isEmpty(rest.getHosts())) {
			throw new IllegalStateException("At least one 'host' is mandatory.");
		}
		for(String host : rest.getHosts()) {
			validateHostBuildTransform(host, index);
		}
		Auth auth = rest.getAuth();
		if(isAnyAttributePresent(auth)) {
			if(auth.getType() == null) {
				auth.setType("basic");
			}
			if(!("basic".equals(auth.getType()) || "bearer".equals(auth.getType()))) {
				throw new IllegalStateException("Invalid 'type'. Supported types are 'basic' & 'bearer'.");
			}
			if(!(StringUtils.hasText(auth.getId()) && StringUtils.hasText(auth.getSecret()))) {
				throw new IllegalStateException("Both 'id' and 'secret' are mandatory.");
			}
			if("bearer".equals(auth.getType())) {
				if(!StringUtils.hasText(auth.getTokenUri())) {
					throw new IllegalStateException("Token uri is mandatory for 'bearer' auth type.");
				}
			}
		}		
	}
	
	/**
	 * 
	 * @param host
	 * @param index
	 */
	private void validateHostBuildTransform(String host, int index) {
		if(!StringUtils.hasText(host)) {
			throw new IllegalStateException("Invalid host - " + host);
		}
		if(host.charAt(host.length() - 1) == '*') {
			host = host.substring(0, host.length() - 1);
			for(String patternHost : patternMatchingHosts.keySet()) {
				if(host.startsWith(patternHost) || patternHost.startsWith(host)) {
					throw new IllegalStateException("Duplicate host - " + host);
				}
			}
			// Need to take a decision on whether to allow strict hosts with matching pattern host.
			// Now both are allowed.
			//for(String strictHost : strictMatchingHosts.keySet()) {
			//	if(strictHost.startsWith(host)) {
			//		throw new IllegalStateException("Duplicate host - " + host);
			//	}
			//}
			patternMatchingHosts.put(host, index);
		} else {
			if(strictMatchingHosts.containsKey(host)) {
				throw new IllegalStateException("Duplicate host - " + host);
			}
			// Need to take a decision on whether to allow strict hosts with matching pattern host.
			// Now both are allowed.
			//for(String patternHost : patternMatchingHosts.keySet()) {
			//	if(host.startsWith(patternHost)) {
			//		throw new IllegalStateException("Duplicate host - " + host);
			//	}
			//}
			strictMatchingHosts.put(host,  index);
		}
	}

	/**
	 * 
	 * @param auth
	 * @return
	 */
	private boolean isAnyAttributePresent(Auth auth) {
		if(StringUtils.hasText(auth.getType()) ||
			StringUtils.hasText(auth.getId()) ||
			StringUtils.hasText(auth.getSecret()) ||
			StringUtils.hasText(auth.getTokenUri()) ||
			auth.canUseRequestToken) {
			return true;
		}
		return false;
	}
	
	public static class RestConfig {

		private final List<String> hosts = new ArrayList<String>();
		private final Auth auth = new Auth();
		private final Map<String, String> headers = new HashMap<String, String>();;
		private final Map<String, String> cookies = new HashMap<String, String>();;

		/**
		 * @return the hosts
		 */
		public List<String> getHosts() {
			return hosts;
		}

		/**
		 * @return the auth
		 */
		public Auth getAuth() {
			return auth;
		}

		/**
		 * @return the headers
		 */
		public Map<String, String> getHeaders() {
			return headers;
		}

		/**
		 * @return the cookies
		 */
		public Map<String, String> getCookies() {
			return cookies;
		}
	}

	public static class Auth {

		private String type;
		private String id;
		private String secret;
		private String username;
		private String password;
		private String tokenUri;		
		private boolean canUseRequestToken;
		private boolean canUseExpiresIn;
		private Map<String, String> customHeaders;
		private boolean useFormDataCred;
		private int tokenClockSkew;
        private String scope;

        /**
         * @return the scope
         */
        public String getScope() {
            return scope;
        }

        /**
         * @param scope the scope to set
         */
        public void setScope(String scope) {
            this.scope = scope;
        }

		/**
		 * @return the type
		 */
		public String getType() {
			return type;
		}

		/**
		 * @param type the type to set
		 */
		public void setType(String type) {
			this.type = type;
		}

		/**
		 * @return the id
		 */
		public String getId() {
			return id;
		}

		/**
		 * @param id the id to set
		 */
		public void setId(String id) {
			this.id = id;
		}

		/**
		 * @return the secret
		 */
		public String getSecret() {
			return secret;
		}

		/**
		 * @param secret the secret to set
		 */
		public void setSecret(String secret) {
			this.secret = secret;
		}

		/**
		 * @return the username
		 */
		public String getUsername() {
			return username;
		}

		/**
		 * @param username the username to set
		 */
		public void setUsername(String username) {
			this.username = username;
		}

		/**
		 * @return the password
		 */
		public String getPassword() {
			return password;
		}

		/**
		 * @param password the password to set
		 */
		public void setPassword(String password) {
			this.password = password;
		}

		/**
		 * @return the tokenUri
		 */
		public String getTokenUri() {
			return tokenUri;
		}

		/**
		 * @param tokenUri the tokenUri to set
		 */
		public void setTokenUri(String tokenUri) {
			this.tokenUri = tokenUri;
		}

		/**
		 * @return the canUseRequestToken
		 */
		public boolean isCanUseRequestToken() {
			return canUseRequestToken;
		}

		/**
		 * @param canUseRequestToken the canUseRequestToken to set
		 */
		public void setCanUseRequestToken(boolean canUseRequestToken) {
			this.canUseRequestToken = canUseRequestToken;
		}

		/**
		 * @return the canUseExpiresIn
		 */
		public boolean isCanUseExpiresIn() {
			return canUseExpiresIn;
		}

		/**
		 * @param canUseExpiresIn the canUseExpiresIn to set
		 */
		public void setCanUseExpiresIn(boolean canUseExpiresIn) {
			this.canUseExpiresIn = canUseExpiresIn;
		}
		
		/**
		 * @return the customHeaders
		 */
		public Map<String, String> getCustomHeaders() {
			return customHeaders;
		}

		/**
		 * @param customHeaders the customHeaders to set
		 */
		public void setCustomHeaders(Map<String, String> customHeaders) {
			this.customHeaders = customHeaders;
		}

		public boolean isUseFormDataCred() {
			return useFormDataCred;
		}

		public void setUseFormDataCred(boolean useFormDataCred) {
			this.useFormDataCred = useFormDataCred;
		}

		/**
		 * @return the tokenClockSkew
		 */
		public int getTokenClockSkew() {
			return tokenClockSkew;
		}

		/**
		 * @param tokenClockSkew the tokenClockSkew to set
		 */
		public void setTokenClockSkew(int tokenClockSkew) {
			this.tokenClockSkew = tokenClockSkew;
		}
  }

  public static class EndPoint {

		private String serviceName;
		private String apiEndPoint;

		/**
		 * @return the serviceName
		 */
		public String getServiceName() {
			return serviceName;
		}

		/**
		 * @param serviceName the serviceName to set
		 */
		public void setServiceName(String serviceName) {
			this.serviceName = serviceName;
		}

		/**
		 * @return the apiEndPoint
		 */
		public String getApiEndPoint() {
			return apiEndPoint;
		}

		/**
		 * @param apiEndPoint the apiEndPoint to set
		 */
		public void setApiEndPoint(String apiEndPoint) {
			this.apiEndPoint = apiEndPoint;
		}
	}
}