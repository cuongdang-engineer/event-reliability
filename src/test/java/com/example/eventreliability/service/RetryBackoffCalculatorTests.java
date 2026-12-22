package com.example.eventreliability.service;

import java.time.Duration;

import com.example.eventreliability.config.EventReliabilityOutboxProperties;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

class RetryBackoffCalculatorTests {

  @ParameterizedTest
  @CsvSource({
      "1, 5",
      "2, 10",
      "3, 20",
      "4, 40",
      "5, 80",
      "6, 160",
      "7, 320",
      "8, 600",
      "9, 600",
      "2147483647, 600"
  })
  void doublesBackoffUpToMaximum(int failedAttempts, long expectedSeconds) {
    var calculator = buildCalculator(Duration.ofSeconds(5), Duration.ofMinutes(10));

    assertThat(calculator.calculateBackoff(failedAttempts)).isEqualTo(Duration.ofSeconds(expectedSeconds));
  }

  @Test
  void doesNotOverflowWithLargestMaximum() {
    var largestDuration = Duration.ofSeconds(Long.MAX_VALUE);
    var calculator = buildCalculator(Duration.ofSeconds(5), largestDuration);

    assertThat(calculator.calculateBackoff(Integer.MAX_VALUE)).isEqualTo(largestDuration);
  }

  private RetryBackoffCalculator buildCalculator(Duration initialBackoff, Duration maxBackoff) {
    return new RetryBackoffCalculator(new EventReliabilityOutboxProperties(
        "outbox-events", Duration.ofSeconds(1), 50, 10, initialBackoff, maxBackoff));
  }

}
