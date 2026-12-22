package com.example.eventreliability.inbox.config;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("event-reliability.inbox")
public record EventReliabilityInboxProperties(
    @DefaultValue("outbox-events") String topic,
    @DefaultValue("1s") Duration pollInterval,
    @DefaultValue("50") int batchSize,
    @DefaultValue("10") int maxAttempts,
    @DefaultValue("5s") Duration initialBackoff,
    @DefaultValue("10m") Duration maxBackoff,
    @DefaultValue("5s") Duration storeRetryInterval) {

  private static final Duration LONGEST_STORE_RETRY_INTERVAL = Duration.ofMinutes(1);

  public EventReliabilityInboxProperties {
    requireValid(!topic.isBlank(), "topic", "must not be blank");
    requireValid(pollInterval.isPositive(), "poll-interval", "must be positive");
    requireValid(batchSize >= 1, "batch-size", "must be at least 1");
    requireValid(maxAttempts >= 1, "max-attempts", "must be at least 1");
    requireValid(initialBackoff.isPositive(), "initial-backoff", "must be positive");
    requireValid(maxBackoff.compareTo(initialBackoff) >= 0, "max-backoff", "must not be below initial-backoff");
    requireValid(storeRetryInterval.isPositive(), "store-retry-interval", "must be positive");
    requireValid(storeRetryInterval.compareTo(LONGEST_STORE_RETRY_INTERVAL) <= 0,
        "store-retry-interval", "must not be above 1m");
  }

  private static void requireValid(boolean valid, String property, String rule) {
    if (!valid) {
      throw new IllegalArgumentException("event-reliability.inbox." + property + " " + rule);
    }
  }

}
