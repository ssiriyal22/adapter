package com.aa.nxop.autoconfiguration.rest;

import com.aa.nxop.security.oidc.AccessTokenRequest;
import com.aa.nxop.security.oidc.OAuthFlow;
import com.aa.nxop.security.oidc.OIDCSAMLHandler;
import com.aa.nxop.security.oidc.TokenEnvelope;
import java.io.IOException;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;

/**
 * TokenRespository
 *
 * @author 280753
 * @version 1.0
 * @since 9/18/2025
 */
public class TokenRepository {

  private static final Logger LOG = LoggerFactory.getLogger(TokenRepository.class);

  private static final String OAUTH2_EXP_ATTR = "exp";
  private final Map<String, Token> tokenMap = new HashMap<String, Token>();
  private OIDCSAMLHandler oidcSamlHandler = null;

  public TokenRepository(OIDCSAMLHandler oidcSamlHandler) {
    this.oidcSamlHandler = oidcSamlHandler;
  }

  /**
   * @param customTokenKey
   * @return
   * @throws IOException
   */
  public Token getCustomToken(String customTokenKey) {
    Token token = tokenMap.get(customTokenKey);
    if (token == null || token.isExpired()) {
      return null;
    } else {
      return token;
    }
  }

  /**
   * @param value
   * @param expiry
   * @throws IOException
   */
  public void storeCustomToken(String customTokenKey, String value, int expiry) {
    Token token = new Token().setValue(value);
    token.setExpiresAt(expiry);
    tokenMap.put(customTokenKey, token);
  }

  /**
   * @param auth
   * @return
   * @throws IOException
   */
  public Token getToken(EgressConfig.Auth auth) throws IOException {
    String key = auth.getTokenUri() + ":" + auth.getId();
    if (isPasswordCredential(auth)) {
      key += ":" + auth.getUsername();
    }
    Token token = tokenMap.get(key);
    if (token == null || token.isExpired()) {
      token = issueToken(auth);
      tokenMap.put(key, token);
    }

    return token;
  }

  /**
   * @param auth
   * @return
   * @throws IOException
   */
  private Token issueToken(EgressConfig.Auth auth) throws IOException {
    AccessTokenRequest request = new AccessTokenRequest();
    if (isPasswordCredential(auth)) {
      request.setOAuthFlow(OAuthFlow.PASSWORD_CREDENTIALS);
      request.setUsername(auth.getUsername());
      request.setPassword(auth.getPassword());
    } else {
      request.setOAuthFlow(OAuthFlow.CLIENT_CREDENTIALS);
    }
    request.setTokenUrl(auth.getTokenUri());
    request.setClientId(auth.getId());
    request.setClientSecret(auth.getSecret());
    if (null != auth.getCustomHeaders()) {
      request.setCustomHeaders(auth.getCustomHeaders());
    }
    if (null != auth.getScope()) {
      request.setScopes(auth.getScope());
    }
    Token token = null;
    try {
      TokenEnvelope envelope = oidcSamlHandler.getAccessToken(request);

      if (envelope.getError() == null) {
        if (envelope.getAccessToken() != null) {
          token = new Token().setValue(envelope.getAccessToken().getRaw());
          if (envelope.getAccessToken().getPayloadMap() != null
              && envelope.getAccessToken().getPayloadMap().get(OAUTH2_EXP_ATTR) != null) {
            token.setExpiresAt(
                (int) envelope.getAccessToken().getPayloadMap().get(OAUTH2_EXP_ATTR));
          } else if (auth.isCanUseExpiresIn() && envelope.getExpiresIn() > 0) {
            token.setExpiresAt((int) (System.currentTimeMillis() / 1000) + envelope.getExpiresIn());
          }
        } else {
          LOG.error("Raw response - {}", envelope.getRaw());
          throw new IOException("Invalid access token response.");
        }
      } else {
        LOG.error("AccessToken error - {}", envelope.getError());
        LOG.error("Raw response - {}", envelope.getRaw());
        throw new IOException(envelope.getError());
      }
    } catch (NoSuchAlgorithmException e) {
      throw new IOException(e.getMessage(), e);
    }

    return token;
  }

  /**
   * @param auth
   * @return
   */
  private boolean isPasswordCredential(EgressConfig.Auth auth) {
    return StringUtils.hasText(auth.getUsername()) && StringUtils.hasText(auth.getPassword());
  }

  public static class Token {
    private String value;
    private int expiresAt;

    /**
     * @return the value
     */
    public String getValue() {
      return value;
    }

    /**
     * @param value the value to set
     */
    private Token setValue(String value) {
      this.value = value;
      return this;
    }

    /**
     * @return the expiresAt
     */
    public int getExpiresAt() {
      return expiresAt;
    }

    /**
     * @param expiresAt the expiresAt to set
     */
    private Token setExpiresAt(int expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }

    public boolean isExpired() {
      return System.currentTimeMillis() / 1000 > expiresAt - 30;
    }
  }
}
