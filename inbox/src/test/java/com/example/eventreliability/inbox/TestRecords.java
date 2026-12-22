package com.example.eventreliability.inbox;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.apache.kafka.clients.producer.ProducerRecord;

public final class TestRecords {

  private TestRecords() {
  }

  public static ProducerRecord<Object, Object> buildRecord(
      String key, String value, String eventId, String eventType) {
    var record = new ProducerRecord<Object, Object>("outbox-events", 0, encode(key), encode(value));
    addHeader(record, "event-id", eventId);
    addHeader(record, "event-type", eventType);
    return record;
  }

  public static ProducerRecord<Object, Object> buildValidRecord(String key) {
    return buildRecord(key, "{\"total\": 10}", UUID.randomUUID().toString(), "OrderPlaced");
  }

  private static void addHeader(ProducerRecord<Object, Object> record, String name, String value) {
    if (value != null) {
      record.headers().add(name, encode(value));
    }
  }

  private static byte[] encode(String text) {
    return text == null ? null : text.getBytes(StandardCharsets.UTF_8);
  }

}
