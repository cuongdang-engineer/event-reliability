package com.example.eventreliability.inbox.config;

import java.time.Duration;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventReliabilityInboxPropertiesTests {

  @Test
  void bindsDefaults() {
    var inboxProperties = bindProperties(Map.of());

    assertThat(inboxProperties).isEqualTo(new EventReliabilityInboxProperties(
        "outbox-events", Duration.ofSeconds(1), 50, 10, Duration.ofSeconds(5), Duration.ofMinutes(10),
        Duration.ofSeconds(5)));
  }

  @Test
  void acceptsLongestStoreRetryInterval() {
    var inboxProperties = bindProperties(Map.of("event-reliability.inbox.store-retry-interval", "1m"));

    assertThat(inboxProperties.storeRetryInterval()).isEqualTo(Duration.ofMinutes(1));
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
      "max-backoff, 4s",
      "store-retry-interval, 0s",
      "store-retry-interval, -1s",
      "store-retry-interval, 61s"
  })
  void rejectsInvalidValue(String property, String value) {
    assertThatThrownBy(() -> bindProperties(Map.of("event-reliability.inbox." + property, value)))
        .rootCause()
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("event-reliability.inbox." + property + " ");
  }

  private EventReliabilityInboxProperties bindProperties(Map<String, String> values) {
    var binder = new Binder(new MapConfigurationPropertySource(values));
    return binder.bindOrCreate("event-reliability.inbox", EventReliabilityInboxProperties.class);
  }

}
