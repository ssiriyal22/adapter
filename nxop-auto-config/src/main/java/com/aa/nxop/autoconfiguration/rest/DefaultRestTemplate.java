package com.aa.nxop.autoconfiguration.rest;

import java.io.IOException;
import java.net.URI;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.client.ClientHttpRequest;
import org.springframework.http.client.ClientHttpRequestFactory;
import org.springframework.http.client.ClientHttpRequestInterceptor;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.client.OAuth2AuthorizedClient;
import org.springframework.security.oauth2.client.authentication.OAuth2AuthenticationToken;
import org.springframework.security.oauth2.client.web.OAuth2AuthorizedClientRepository;
import org.springframework.security.oauth2.core.AbstractOAuth2Token;
import org.springframework.util.CollectionUtils;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import com.aa.nxop.autoconfiguration.rest.EgressConfig.Auth;
import com.aa.nxop.autoconfiguration.rest.EgressConfig.RestConfig;
import com.aa.nxop.autoconfiguration.transaction.TransactionContext;

import jakarta.servlet.http.HttpServletRequest;

public class DefaultRestTemplate extends RestTemplate {

	private static final Logger LOGGER = LoggerFactory.getLogger(DefaultRestTemplate.class);

	private EgressConfig egressConfig;
	private TokenRepository tokenRepository = null;
	private OAuth2AuthorizedClientRepository clientRepository = null;

	public DefaultRestTemplate(EgressConfig egressConfig, 
							   TokenRepository repository) {
		this(egressConfig, repository, null);
	}
	
	public DefaultRestTemplate(EgressConfig egressConfig, 
							   TokenRepository repository, 
							   OAuth2AuthorizedClientRepository clientRepository) {
		super();
		this.egressConfig = egressConfig;
		this.tokenRepository = repository;
		this.clientRepository = clientRepository;
		this.setRequestFactory(getClientHttpRequestFactory(egressConfig));
		this.getInterceptors().add(getClientHttpRequestInterceptor());
	}
	
	/**
	 * Creates the {@link ClientHttpRequestFactory} with connect timeout and read timeout.
	 * 
	 * @param egressConfig
	 * @return
	 */
	private ClientHttpRequestFactory getClientHttpRequestFactory(EgressConfig egressConfig) {
		SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
		factory.setConnectTimeout(egressConfig.getConnectTimeout());
		factory.setReadTimeout(egressConfig.getReadTimeout());
		return factory;
	}	
	
	/**
	 * Gets the client Http Requestor which has additional logic to perform logging on error
	 * 
	 * @return
	 */
	private ClientHttpRequestInterceptor getClientHttpRequestInterceptor() {
		return (request, body, execution) -> {
			ClientHttpResponse response = execution.execute(request, body);
			if (response.getStatusCode().isError()) {
				logRequest(body);
				logResponse(response);
			}
			return response;
		};
	}

	/**
	 * Log Request
	 * 
	 * @param body
	 */
	private void logRequest(final byte[] body) {
		LOGGER.error("Request - {}", new String(body));
	}

	/**
	 * Log Response
	 * 
	 * @param response
	 * @throws IOException
	 */
	private void logResponse(final ClientHttpResponse response) throws IOException {
		LOGGER.error("Response status - {}", response.getStatusCode());
	}


	/**
	 * Gets the configurations for the given service which are internally loaded from configurations
	 * or application properties
	 * 
	 * @param serviceName
	 * @return
	 */
	public ServiceConfig getConfigForService(String serviceName) {
		return egressConfig.getServiceConfigMap().get(serviceName);
	}

    /*
    The createRequest(URI url, HttpMethod method) method in your DefaultRestTemplate class
     overrides the protected method from RestTemplate.
     It is called internally by the RestTemplate whenever you execute an HTTP request,
      such as when you call methods like getForObject(), postForEntity(), exchange(), etc.
       This method is responsible for creating the actual HTTP request object before it is sent,
       allowing you to customize headers or other request properties.
    * */
	@Override
	protected ClientHttpRequest createRequest(URI url, HttpMethod method) throws IOException {
		ClientHttpRequest req = super.createRequest(url, method);
		HttpHeaders headers = getHeaders(url.toString(), req.getHeaders());
		if (null != headers) {
			req.getHeaders().putAll(headers);
		}
		return req;
	}

	/**
	 * 
	 * @param url
	 * @param currentHeaders
	 * @return
	 * @throws IOException
	 */
	public HttpHeaders getHeaders(String url, HttpHeaders currentHeaders) throws IOException {
		Number index = egressConfig.getStrictMatchingHosts().get(url);
		if (index == null) {
			for (String patternHost : egressConfig.getPatternMatchingHosts().keySet()) {
				if (url.startsWith(patternHost)) {
					index = egressConfig.getPatternMatchingHosts().get(patternHost);
				}
			}
		}
		HttpHeaders headers = null;
		if (index != null) {
			LOGGER.trace("Decorating with RestConfig at index {}.", index);
			headers = getRequestHeaders(egressConfig.getRest().get(index.intValue()), currentHeaders);
		} else {
			LOGGER.info("No matching host found for the url - {}", url);
		}
		return headers;
	}

	/**
	 * 
	 * @param restConfig
	 * @param currentHeaders
	 * @return
	 * @throws IOException
	 */
	private HttpHeaders getRequestHeaders(RestConfig restConfig, HttpHeaders currentHeaders)
			throws IOException {
		HttpHeaders headers = null;
		if ("basic".equals(restConfig.getAuth().getType())) {
			headers = getBasicAuthConfig(restConfig.getAuth());
		} else if ("bearer".equals(restConfig.getAuth().getType())) {
			headers = getBearerTokenConfig(restConfig.getAuth());
		}
		headers = addHeaderAndCookies(restConfig, headers, currentHeaders);

		return headers;
	}

	/**
	 * 
	 * @param auth
	 * @return
	 */
	private HttpHeaders getBasicAuthConfig(Auth auth) {
		HttpHeaders headers = new HttpHeaders();
		headers.setBasicAuth(auth.getId(), auth.getSecret());
		return headers;
	}

	/**
	 * 
	 * @param auth
	 * @return
	 * @throws IOException
	 */
	private HttpHeaders getBearerTokenConfig(Auth auth) throws IOException {
		String token = null;
		if (auth.isCanUseRequestToken()) {
			token = getTokenFromContext();
		}
		if (token == null) {
			token = tokenRepository.getToken(auth).getValue();
		}
		HttpHeaders headers = new HttpHeaders();
		headers.setBearerAuth(token);
		return headers;
	}

	/**
	 * 
	 * @return
	 */
	private String getTokenFromContext() {
		Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
		if(authentication != null) { // Case when the DefaultRestTemplate is called from un-authenticated context, 
			                         // like from a message listener or scheduler.  
			if(clientRepository != null && authentication instanceof OAuth2AuthenticationToken) {
				// OAuth 2.0 Login, invoked when APIs are accessed via Swagger			
				RequestAttributes requestAttributes = RequestContextHolder.getRequestAttributes();
				if (requestAttributes instanceof ServletRequestAttributes) {
			        HttpServletRequest request = ((ServletRequestAttributes)requestAttributes).getRequest();
			        String registrationId = ((OAuth2AuthenticationToken)authentication).getAuthorizedClientRegistrationId();
					OAuth2AuthorizedClient client = clientRepository.loadAuthorizedClient(registrationId, authentication, request);
					if(client != null) {
						return client.getAccessToken().getTokenValue();
					}
				}
			} else {
				// OAuth 2.0 Resource Server
				Object credentials = authentication.getCredentials();
				if (credentials!= null && credentials instanceof AbstractOAuth2Token) {
					return ((AbstractOAuth2Token)credentials).getTokenValue();
				}
			}
		}

		return null;
	}

	/**
	 * 
	 * @param restConfig
	 * @param headers
	 * @param currentHeaders
	 * @return
	 */
	private HttpHeaders addHeaderAndCookies(RestConfig restConfig, HttpHeaders headers,
			HttpHeaders currentHeaders) {
		headers = headers != null ? headers : new HttpHeaders();
		if (!CollectionUtils.isEmpty(restConfig.getHeaders())) {
			for (Map.Entry<String, String> entry : restConfig.getHeaders().entrySet()) {
				if (!currentHeaders.containsKey(entry.getKey())) {
					headers.add(entry.getKey(), entry.getValue());
				}
			}
		}
		// Setting transaction-id into the request headers.
		if(TransactionContext.getTxId() != null) {
			headers.set(TransactionContext.TXID_KEY, TransactionContext.getTxId());
		}
		if (!CollectionUtils.isEmpty(restConfig.getCookies())) {
			String cookieHeader = null;
			Set<String> currentCookieKeys = new HashSet<String>();
			List<String> currentCookieList = currentHeaders.get(HttpHeaders.COOKIE);
			if (!CollectionUtils.isEmpty(currentCookieList)) {
				// Ideally there should be only one 'Cookie' header.
				// See https://developer.mozilla.org/en-US/docs/Web/HTTP/Cookies &
				// https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Cookie
				if (currentCookieList.size() == 1) {
					cookieHeader = currentCookieList.get(0);
					String[] cookies = cookieHeader.split(";");
					for (String cookie : cookies) {
						int index = cookie.indexOf("=");
						if (index > 0) {
							currentCookieKeys.add(cookie.substring(0, index).trim());
						} else {
							LOGGER.trace("Invalid cookie - {}", cookie.trim());
						}
					}
				} else {
					LOGGER.warn("Invalid 'Cookie' header. Found multiple values. There should be only one.");
					// Stopping here. We are not going to add the cookies as current cookie header itself is
					// wrong. Let remote system reject the request.
					return headers;
				}
			}

			StringBuilder cookieBuilder = new StringBuilder();
			for (Map.Entry<String, String> entry : restConfig.getCookies().entrySet()) {
				if (currentCookieKeys.isEmpty() || !currentCookieKeys.contains(entry.getKey())) {
					cookieBuilder.append(entry.getKey()).append("=").append(entry.getValue()).append("; ");
				}
			}
			if (cookieBuilder.length() != 0) {
				String cookie = cookieHeader == null ? cookieBuilder.toString()
						: cookieBuilder.append(cookieHeader).toString();
				headers.set(HttpHeaders.COOKIE, cookie);
			}
		}
		return headers;
	}
}
