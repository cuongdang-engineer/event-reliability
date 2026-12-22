package com.example.eventreliability.service;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import com.example.eventreliability.OutboxTopicReader;
import com.example.eventreliability.TestcontainersConfiguration;
import com.example.eventreliability.config.EventReliabilityOutboxProperties;
import com.example.eventreliability.scheduler.OutboxPollingScheduler;

import javax.sql.DataSource;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatcher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
@MockitoSpyBean(types = KafkaTemplate.class)
@ExtendWith(OutputCaptureExtension.class)
class OutboxPublishingServiceTests {

  private static final String RESET_FAILED_EVENT_SQL = """
      update outbox_event
      set status = 'PENDING', attempts = 0, next_attempt_at = now()
      where id = :id and status = 'FAILED'
      """;

  private static final String SKIP_FAILED_EVENT_SQL = """
      update outbox_event
      set status = 'PUBLISHED'
      where id = :id and status = 'FAILED'
      """;

  @Autowired
  private OutboxPublishingService outboxPublishingService;

  @Autowired
  private EventReliabilityOutboxProperties outboxProperties;

  @Autowired
  private JdbcClient jdbcClient;

  @Autowired
  private DataSource dataSource;

  @Autowired
  private OutboxTopicReader outboxTopicReader;

  @Autowired
  private KafkaTemplate<String, String> kafkaTemplate;

  @MockitoBean
  private OutboxPollingScheduler outboxPollingScheduler;

  @BeforeEach
  void startWithEmptyOutbox() {
    jdbcClient.sql("truncate table outbox_event").update();
    outboxTopicReader.skipExistingRecords();
  }

  @AfterEach
  void clearInterruptFlag() {
    Thread.interrupted();
  }

  @Test
  void insertedRowGetsDefaults() {
    long id = insertEvent("order-1");

    var event = findEvent(id);

    assertThat(event.status()).isEqualTo("PENDING");
    assertThat(event.attempts()).isZero();
    assertThat(event.eventId()).isNotNull();
    assertThat(event.publishedAt()).isNull();
  }

  @Test
  void producerWaitsAreBounded() {
    assertThat(kafkaTemplate.getProducerFactory().getConfigurationProperties())
        .containsEntry("max.block.ms", "5000")
        .containsEntry("request.timeout.ms", "10000")
        .containsEntry("delivery.timeout.ms", "20000")
        .doesNotContainKeys("acks", "enable.idempotence");
  }

  @Test
  void publishesRecordWithKeyPayloadAndHeaders() {
    var payload = "{\"customer\": \"Zoë\", \"lines\": [1, 2]}";
    long id = insertEvent("order-1", "OrderPlaced", payload);

    int claimedEvents = outboxPublishingService.publishDueEvents();

    var event = findEvent(id);
    var records = outboxTopicReader.readNewRecords();
    var jsonMapper = new JsonMapper();
    assertThat(claimedEvents).isEqualTo(1);
    assertThat(records).hasSize(1);
    var record = records.getFirst();
    assertThat(record.key()).isEqualTo("order-1");
    assertThat(jsonMapper.readTree(record.value())).isEqualTo(jsonMapper.readTree(payload));
    assertThat(readHeader(record, "event-id")).isEqualTo(event.eventId().toString());
    assertThat(readHeader(record, "event-type")).isEqualTo("OrderPlaced");
    assertThat(event.status()).isEqualTo("PUBLISHED");
    assertThat(event.publishedAt()).isNotNull();
  }

  @Test
  void publishesEachAggregateInIdOrder() {
    var expectedEventIds = insertInterleavedEvents(4, 5);

    drainOutbox();

    assertThat(groupEventIdsByAggregate(outboxTopicReader.readNewRecords())).isEqualTo(expectedEventIds);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void retriesFailedSendAfterBackoff(boolean sendThrows, CapturedOutput output) {
    long id = insertEvent("order-1", "OrderPlaced", "{\"secret\": \"hidden-value\"}");
    if (sendThrows) {
      doThrow(new KafkaException("Send failed", new TimeoutException("broker down")))
          .when(kafkaTemplate).send(recordOf("order-1"));
    } else {
      failSendsOf("order-1");
    }

    int firstClaim = outboxPublishingService.publishDueEvents();
    int secondClaim = outboxPublishingService.publishDueEvents();

    var failedEvent = findEvent(id);
    assertThat(firstClaim).isEqualTo(1);
    assertThat(secondClaim).isZero();
    assertThat(failedEvent.status()).isEqualTo("PENDING");
    assertThat(failedEvent.attempts()).isEqualTo(1);
    assertThat(failedEvent.lastError()).contains("TimeoutException", "broker down");
    assertThat(failedEvent.nextAttemptAt()).isAfter(readDatabaseTime());
    assertThat(output).contains("WARN", failedEvent.eventId().toString(), "order-1").doesNotContain("hidden-value");

    reset(kafkaTemplate);
    makeDue(id);
    drainOutbox();

    var publishedEvent = findEvent(id);
    assertThat(publishedEvent.status()).isEqualTo("PUBLISHED");
    assertThat(publishedEvent.lastError()).isNull();
    assertThat(outboxTopicReader.readNewRecords()).hasSize(1);
  }

  @Test
  void storesBackoffOfCurrentFailure() {
    long id = insertEvent("order-1");
    jdbcClient.sql("update outbox_event set attempts = 2 where id = :id").param("id", id).update();
    failSendsOf("order-1");
    var expectedBackoff = outboxProperties.initialBackoff().multipliedBy(4);

    var timeBeforePoll = readDatabaseTime();
    outboxPublishingService.publishDueEvents();
    var timeAfterPoll = readDatabaseTime();

    var event = findEvent(id);
    assertThat(event.attempts()).isEqualTo(3);
    assertThat(event.nextAttemptAt())
        .isBetween(timeBeforePoll.plus(expectedBackoff), timeAfterPoll.plus(expectedBackoff));
  }

  @Test
  void realSendFailureDoesNotLogPayload(CapturedOutput output) {
    var oversizedPayload = "{\"secret\": \"hidden-value\", \"filler\": \"" + "x".repeat(1_100_000) + "\"}";
    long id = insertEvent("order-1", "OrderPlaced", oversizedPayload);

    outboxPublishingService.publishDueEvents();

    var event = findEvent(id);
    assertThat(event.attempts()).isEqualTo(1);
    assertThat(event.lastError()).contains("RecordTooLargeException");
    assertThat(output).contains(event.eventId().toString()).doesNotContain("hidden-value", "xxxxx");
  }

  @Test
  void failingEventOnlyHoldsBackItsOwnAggregate() {
    long failingId = insertEvent("order-1");
    long blockedId = insertEvent("order-1");
    long goodId = insertEvent("order-2");
    failSendsOf("order-1");

    drainOutbox();

    assertThat(findEvent(failingId).attempts()).isEqualTo(1);
    assertThat(findEvent(goodId).status()).isEqualTo("PUBLISHED");
    var blockedEvent = findEvent(blockedId);
    assertThat(blockedEvent.status()).isEqualTo("PENDING");
    assertThat(blockedEvent.attempts()).isZero();
  }

  @ParameterizedTest
  @ValueSource(strings = {RESET_FAILED_EVENT_SQL, SKIP_FAILED_EVENT_SQL})
  void failedEventBlocksItsAggregateUntilResolved(String resolvingSql, CapturedOutput output) {
    long failingId = insertEvent("order-1");
    long blockedId = insertEvent("order-1");
    long goodId = insertEvent("order-2");
    jdbcClient.sql("update outbox_event set attempts = :attempts where id = :id")
        .param("attempts", outboxProperties.maxAttempts() - 1)
        .param("id", failingId)
        .update();
    failSendsOf("order-1");

    drainOutbox();

    var failedEvent = findEvent(failingId);
    assertThat(failedEvent.status()).isEqualTo("FAILED");
    assertThat(failedEvent.attempts()).isEqualTo(outboxProperties.maxAttempts());
    assertThat(failedEvent.lastError()).contains("broker down");
    assertThat(output).contains("ERROR", failedEvent.eventId().toString());
    assertThat(findEvent(blockedId).status()).isEqualTo("PENDING");
    assertThat(findEvent(goodId).status()).isEqualTo("PUBLISHED");

    reset(kafkaTemplate);
    jdbcClient.sql(resolvingSql).param("id", failingId).update();
    drainOutbox();

    assertThat(findEvent(failingId).status()).isEqualTo("PUBLISHED");
    assertThat(findEvent(blockedId).status()).isEqualTo("PUBLISHED");
  }

  @Test
  void skipsAggregateLockedByAnotherInstance() throws SQLException {
    long lockedId = insertEvent("order-1");
    long blockedId = insertEvent("order-1");
    long freeId = insertEvent("order-2");

    try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
      connection.setAutoCommit(false);
      statement.execute("select id from outbox_event where id = " + lockedId + " for update");

      assertTimeoutPreemptively(Duration.ofSeconds(15), this::drainOutbox);

      assertThat(findEvent(freeId).status()).isEqualTo("PUBLISHED");
      assertThat(findEvent(lockedId).status()).isEqualTo("PENDING");
      assertThat(findEvent(blockedId).status()).isEqualTo("PENDING");
      assertThat(outboxTopicReader.readNewRecords()).extracting(ConsumerRecord::key).containsExactly("order-2");
      connection.rollback();
    }
  }

  @Test
  void concurrentPollersPublishEachEventOnceInOrder() throws Exception {
    var expectedEventIds = insertInterleavedEvents(10, 20);
    Callable<Boolean> poller = () -> {
      while (countUnpublishedEvents() > 0) {
        outboxPublishingService.publishDueEvents();
      }
      return true;
    };

    try (var executor = Executors.newFixedThreadPool(4)) {
      var results = executor.invokeAll(List.of(poller, poller, poller, poller), 60, TimeUnit.SECONDS);
      for (var result : results) {
        assertThat(result.get()).isTrue();
      }
    }

    assertThat(groupEventIdsByAggregate(outboxTopicReader.readNewRecords())).isEqualTo(expectedEventIds);
  }

  @Test
  void interruptWhileWaitingForKafkaIsNotAnAttempt() throws InterruptedException {
    long id = insertEvent("order-1");
    doReturn(new CompletableFuture<>()).when(kafkaTemplate).send(recordOf("order-1"));
    var interruptFlagAfterPoll = new AtomicBoolean();
    var poller = Thread.ofPlatform().start(() -> {
      outboxPublishingService.publishDueEvents();
      interruptFlagAfterPoll.set(Thread.currentThread().isInterrupted());
    });

    verify(kafkaTemplate, timeout(10_000)).send(recordOf("order-1"));
    poller.interrupt();
    poller.join(Duration.ofSeconds(10));

    assertThat(poller.isAlive()).isFalse();
    assertThat(interruptFlagAfterPoll).isTrue();
    assertUntouched(id);
  }

  @Test
  void interruptInsideSendIsNotAnAttempt() {
    long id = insertEvent("order-1");
    doAnswer(invocation -> {
      throw new InterruptException("interrupted while fetching metadata");
    }).when(kafkaTemplate).send(recordOf("order-1"));

    outboxPublishingService.publishDueEvents();

    assertThat(Thread.interrupted()).isTrue();
    assertUntouched(id);
  }

  private void assertUntouched(long id) {
    var event = findEvent(id);
    assertThat(event.status()).isEqualTo("PENDING");
    assertThat(event.attempts()).isZero();
    assertThat(event.lastError()).isNull();
  }

  private void drainOutbox() {
    int claimedEvents;
    do {
      claimedEvents = outboxPublishingService.publishDueEvents();
    } while (claimedEvents > 0);
  }

  private void failSendsOf(String aggregateId) {
    doReturn(CompletableFuture.failedFuture(new TimeoutException("broker down")))
        .when(kafkaTemplate).send(recordOf(aggregateId));
  }

  private ProducerRecord<String, String> recordOf(String aggregateId) {
    ArgumentMatcher<ProducerRecord<String, String>> hasAggregateKey =
        record -> record != null && aggregateId.equals(record.key());
    return argThat(hasAggregateKey);
  }

  private Map<String, List<String>> insertInterleavedEvents(int aggregates, int eventsPerAggregate) {
    for (int event = 0; event < eventsPerAggregate; event++) {
      for (int aggregate = 0; aggregate < aggregates; aggregate++) {
        insertEvent("order-" + aggregate);
      }
    }
    return jdbcClient.sql("select aggregate_id, event_id from outbox_event order by id")
        .query((resultSet, rowNumber) -> Map.entry(resultSet.getString("aggregate_id"), resultSet.getString("event_id")))
        .list()
        .stream()
        .collect(Collectors.groupingBy(Map.Entry::getKey,
            Collectors.mapping(Map.Entry::getValue, Collectors.toList())));
  }

  private Map<String, List<String>> groupEventIdsByAggregate(List<ConsumerRecord<String, String>> records) {
    return records.stream()
        .collect(Collectors.groupingBy(ConsumerRecord::key,
            Collectors.mapping(record -> readHeader(record, "event-id"), Collectors.toList())));
  }

  private String readHeader(ConsumerRecord<String, String> record, String name) {
    return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
  }

  private long insertEvent(String aggregateId) {
    return insertEvent(aggregateId, "OrderPlaced", "{\"total\": 10}");
  }

  private long insertEvent(String aggregateId, String eventType, String payload) {
    return jdbcClient.sql("""
            insert into outbox_event (aggregate_id, event_type, payload)
            values (:aggregateId, :eventType, cast(:payload as jsonb))
            returning id
            """)
        .param("aggregateId", aggregateId)
        .param("eventType", eventType)
        .param("payload", payload)
        .query(Long.class)
        .single();
  }

  private void makeDue(long id) {
    jdbcClient.sql("update outbox_event set next_attempt_at = now() where id = :id")
        .param("id", id)
        .update();
  }

  private long countUnpublishedEvents() {
    return jdbcClient.sql("select count(*) from outbox_event where status <> 'PUBLISHED'")
        .query(Long.class)
        .single();
  }

  private OffsetDateTime readDatabaseTime() {
    return jdbcClient.sql("select clock_timestamp()").query(OffsetDateTime.class).single();
  }

  private StoredEvent findEvent(long id) {
    return jdbcClient.sql("""
            select event_id, status, attempts, next_attempt_at, last_error, published_at
            from outbox_event
            where id = :id
            """)
        .param("id", id)
        .query(StoredEvent.class)
        .single();
  }

  private record StoredEvent(
      UUID eventId,
      String status,
      int attempts,
      OffsetDateTime nextAttemptAt,
      String lastError,
      OffsetDateTime publishedAt) {
  }

}
