package com.example.eventreliability.inbox;

import java.time.Duration;
import java.util.UUID;

import com.example.eventreliability.inbox.service.InboxEventHandler;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.json.JsonMapper;

import static com.example.eventreliability.inbox.TestRecords.buildRecord;
import static com.example.eventreliability.inbox.TestRecords.buildValidRecord;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.verify;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
class InboxEndToEndTests {

  @Autowired
  private JdbcClient jdbcClient;

  @Autowired
  private KafkaTemplate<Object, Object> kafkaTemplate;

  @MockitoSpyBean
  private InboxEventHandler inboxEventHandler;

  @Test
  void receivedRecordIsStoredAndProcessed() {
    var eventId = UUID.randomUUID();
    var payload = "{\"customer\": \"Zoë\", \"lines\": [1, 2]}";

    kafkaTemplate.send(buildRecord("order-1", payload, eventId.toString(), "OrderPlaced")).join();

    awaitProcessed("order-1", 1);
    var row = jdbcClient.sql("""
            select event_id, event_type, payload, status, attempts, last_error,
                   processed_at is not null as processed
            from inbox_event
            where aggregate_id = 'order-1'
            """)
        .query(StoredRow.class)
        .single();
    var jsonMapper = new JsonMapper();
    assertThat(row.eventId()).isEqualTo(eventId);
    assertThat(row.eventType()).isEqualTo("OrderPlaced");
    assertThat(jsonMapper.readTree(row.payload())).isEqualTo(jsonMapper.readTree(payload));
    assertThat(row.status()).isEqualTo("PROCESSED");
    assertThat(row.attempts()).isZero();
    assertThat(row.lastError()).isNull();
    assertThat(row.processed()).isTrue();
  }

  @Test
  void repeatedEventIdIsStoredAndHandledOnce() {
    var eventId = UUID.randomUUID().toString();

    kafkaTemplate.send(buildRecord("order-2", "{}", eventId, "OrderPlaced")).join();
    kafkaTemplate.send(buildRecord("order-2", "{}", eventId, "OrderPlaced")).join();
    kafkaTemplate.send(buildValidRecord("order-3")).join();

    awaitProcessed("order-3", 1);
    awaitProcessed("order-2", 1);
    verify(inboxEventHandler).handle(argThat(event -> event.aggregateId().equals("order-2")));
  }

  private void awaitProcessed(String aggregateId, long expectedRows) {
    await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(jdbcClient.sql("""
            select count(*) from inbox_event where aggregate_id = :aggregateId and status = 'PROCESSED'
            """)
        .param("aggregateId", aggregateId)
        .query(Long.class)
        .single()).isEqualTo(expectedRows));
  }

  private record StoredRow(
      UUID eventId,
      String eventType,
      String payload,
      String status,
      int attempts,
      String lastError,
      boolean processed) {
  }

}
