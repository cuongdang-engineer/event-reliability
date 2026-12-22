package com.example.eventreliability.common;

import java.time.Duration;

public class RetryBackoffCalculator {

  private final Duration initialBackoff;
  private final Duration maxBackoff;

  public RetryBackoffCalculator(Duration initialBackoff, Duration maxBackoff) {
    this.initialBackoff = initialBackoff;
    this.maxBackoff = maxBackoff;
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
