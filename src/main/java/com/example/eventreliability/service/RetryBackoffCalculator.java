package com.example.eventreliability.service;

import java.time.Duration;

import com.example.eventreliability.config.EventReliabilityOutboxProperties;

import org.springframework.stereotype.Component;

@Component
public class RetryBackoffCalculator {

  private final Duration initialBackoff;
  private final Duration maxBackoff;

  public RetryBackoffCalculator(EventReliabilityOutboxProperties outboxProperties) {
    this.initialBackoff = outboxProperties.initialBackoff();
    this.maxBackoff = outboxProperties.maxBackoff();
  }

  public Duration calculateBackoff(int failedAttempts) {
    var largestDoublableBackoff = maxBackoff.dividedBy(2);
    var backoff = initialBackoff;
    for (int attempt = 1; attempt < failedAttempts; attempt++) {
      if (backoff.compareTo(largestDoublableBackoff) > 0) {
        return maxBackoff;
      }
      backoff = backoff.multipliedBy(2);
    }
    return backoff;
  }

}
