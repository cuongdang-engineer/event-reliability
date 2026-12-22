package com.example.replaypublisher.config;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("replay-publisher.outbox")
public record ReplayPublisherOutboxProperties(
    @DefaultValue("outbox-events") String topic,
    @DefaultValue("1s") Duration pollInterval,
    @DefaultValue("50") int batchSize,
    @DefaultValue("10") int maxAttempts,
    @DefaultValue("5s") Duration initialBackoff,
    @DefaultValue("10m") Duration maxBackoff) {

  public ReplayPublisherOutboxProperties {
    requireValid(!topic.isBlank(), "topic", "must not be blank");
    requireValid(pollInterval.isPositive(), "poll-interval", "must be positive");
    requireValid(batchSize >= 1, "batch-size", "must be at least 1");
    requireValid(maxAttempts >= 1, "max-attempts", "must be at least 1");
    requireValid(initialBackoff.isPositive(), "initial-backoff", "must be positive");
    requireValid(maxBackoff.compareTo(initialBackoff) >= 0, "max-backoff", "must not be below initial-backoff");
  }

  private static void requireValid(boolean valid, String property, String rule) {
    if (!valid) {
      throw new IllegalArgumentException("replay-publisher.outbox." + property + " " + rule);
    }
  }

}
