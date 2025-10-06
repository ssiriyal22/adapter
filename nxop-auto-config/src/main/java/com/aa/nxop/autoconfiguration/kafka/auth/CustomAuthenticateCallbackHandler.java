package com.aa.nxop.autoconfiguration.kafka.auth;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import javax.security.auth.callback.Callback;
import javax.security.auth.callback.UnsupportedCallbackException;
import javax.security.auth.login.AppConfigurationEntry;

import org.apache.kafka.common.security.auth.AuthenticateCallbackHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.msk.auth.iam.IAMClientCallbackHandler;


/**
 * Authentication callback handler for AWS MSK IAM
 * @author 976571
 * @version 1.0
 * @since 09/18/2025
 */

public class CustomAuthenticateCallbackHandler implements AuthenticateCallbackHandler {

   private static final Logger LOGGER = LoggerFactory.getLogger(CustomAuthenticateCallbackHandler.class);

   private IAMClientCallbackHandler delegate = new IAMClientCallbackHandler();

  @Override
  public void configure(Map<String, ?> configs, String mechanism, List<AppConfigurationEntry> jaasConfigEntries) {
    if ("AWS_MSK_IAM".equalsIgnoreCase(mechanism)) {
      delegate = new IAMClientCallbackHandler();
    } else {
      throw new IllegalArgumentException("Unsupported SASL mechanism: " + mechanism);
    }
    delegate.configure(configs, mechanism, jaasConfigEntries);
  }

    @Override
    public void handle(Callback[] callbacks) throws IOException, UnsupportedCallbackException {
      delegate.handle(callbacks);
    }

    @Override
    public void close() {
      delegate.close();
    }
}
