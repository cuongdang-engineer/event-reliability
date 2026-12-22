package com.example.eventreliability.config;

import java.time.Duration;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventReliabilityOutboxPropertiesTests {

  @Test
  void bindsDefaults() {
    var outboxProperties = bindProperties(Map.of());

    assertThat(outboxProperties).isEqualTo(new EventReliabilityOutboxProperties(
        "outbox-events", Duration.ofSeconds(1), 50, 10, Duration.ofSeconds(5), Duration.ofMinutes(10)));
  }

  @ParameterizedTest
  @CsvSource({
      "topic, ''",
      "topic, ' '",
      "poll-interval, 0s",
      "poll-interval, -1s",
      "batch-size, 0",
      "max-attempts, 0",
      "initial-backoff, 0s",
      "initial-backoff, -1s",
      "max-backoff, 4s"
  })
  void rejectsInvalidValue(String property, String value) {
    assertThatThrownBy(() -> bindProperties(Map.of("event-reliability.outbox." + property, value)))
        .rootCause()
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("event-reliability.outbox." + property + " ");
  }

  private EventReliabilityOutboxProperties bindProperties(Map<String, String> values) {
    var binder = new Binder(new MapConfigurationPropertySource(values));
    return binder.bindOrCreate("event-reliability.outbox", EventReliabilityOutboxProperties.class);
  }

}
