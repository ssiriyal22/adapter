package com.aa.nxop.autoconfiguration.kafka.auth;

import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.AWSAuthConfig;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.util.Assert;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;

/**
 * Authentication Manager for AWS MSK with IAM.
 * Provides methods to obtain AWS credentials providers for Kafka clients
 * and manages authentication profiles.
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */
public final class KafkaAuthManager {

  private static final Map<String, AWSAuthConfig> authProfiles = new ConcurrentHashMap<>();

  /**
   * Returns whether a profile with the given ID exists.
   */
  public static boolean isProfileExists(String profileId) {
    return authProfiles.get(profileId) != null;
  }

  private KafkaAuthManager() {
    // Prevent instantiation
  }

/* public static boolean isAwsCredentialsValid(AWSAuthConfig authConfig) {
    try {
      AwsCredentialsProvider credentialsProvider =
          StaticCredentialsProvider.create(AwsBasicCredentials.create(authConfig.getAccessKeyId(), authConfig.getSecretAccessKey()));
      StsClient stsClient = StsClient.builder()
          .credentialsProvider(credentialsProvider)
          .region(Region.of(authConfig.getRegion()))
          .build();
      stsClient.getCallerIdentity();
      return true;
    } catch (Exception e) {
      return false;
    }
  }*/

  public static void registerProfile(String authProfileId, AWSAuthConfig authConfig) {
    Assert.isNull(authProfiles.get(authProfileId),
        "Another authentication configuration exists with the same id - " + authProfileId);
    authProfiles.put(authProfileId, authConfig);
  }


}