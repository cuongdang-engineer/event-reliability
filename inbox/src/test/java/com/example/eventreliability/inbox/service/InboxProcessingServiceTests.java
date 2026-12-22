package com.example.eventreliability.inbox.service;

import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.example.eventreliability.inbox.AbstractInboxIntegrationTest;
import com.example.eventreliability.inbox.config.EventReliabilityInboxProperties;
import com.example.eventreliability.inbox.model.InboxEvent;
import com.example.eventreliability.inbox.scheduler.InboxPollingScheduler;

import javax.sql.DataSource;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatcher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;

@ExtendWith(OutputCaptureExtension.class)
class InboxProcessingServiceTests extends AbstractInboxIntegrationTest {

  private static final String RESET_FAILED_EVENT_SQL = """
      update inbox_event
      set status = 'PENDING', attempts = 0, next_attempt_at = now()
      where id = :id and status = 'FAILED'
      """;

  private static final String SKIP_FAILED_EVENT_SQL = """
      update inbox_event
      set status = 'PROCESSED'
      where id = :id and status = 'FAILED'
      """;

  @Autowired
  private InboxProcessingService inboxProcessingService;

  @Autowired
  private EventReliabilityInboxProperties inboxProperties;

  @Autowired
  private DataSource dataSource;

  @BeforeEach
  void createHandlerTable() {
    jdbcClient.sql("drop table if exists handler_write").update();
    jdbcClient.sql("create table handler_write (aggregate_id text unique deferrable initially deferred)").update();
  }

  @AfterEach
  void clearInterruptFlag() {
    Thread.interrupted();
  }

  @Test
  void handlerGetsTheStoredEvent() {
    long id = insertEvent("order-1");

    int handledEvents = inboxProcessingService.processDueEvents();

    var event = findEvent(id);
    assertThat(handledEvents).isEqualTo(1);
    assertThat(event.status()).isEqualTo("PROCESSED");
    assertThat(event.processedAt()).isNotNull();
    verify(inboxEventHandler).handle(
        new InboxEvent(id, event.eventId(), "order-1", "OrderPlaced", "{\"total\": 10}", 0));
  }

  @Test
  void handlerWriteIsKeptOnSuccess() {
    insertEvent("order-1");
    doAnswer(invocation -> {
      writeFromHandler("order-1");
      return null;
    }).when(inboxEventHandler).handle(any());

    inboxProcessingService.processDueEvents();

    assertThat(countHandlerWrites()).isEqualTo(1);
  }

  @Test
  void handlerWriteIsRolledBackOnFailure() {
    long id = insertEvent("order-1");
    doAnswer(invocation -> {
      writeFromHandler("order-1");
      throw new IllegalStateException("handler broke");
    }).when(inboxEventHandler).handle(any());

    inboxProcessingService.processDueEvents();

    assertThat(countHandlerWrites()).isZero();
    assertThat(findEvent(id).attempts()).isEqualTo(1);
  }

  @Test
  void failedCommitIsAnAttempt() {
    long id = insertEvent("order-1");
    doAnswer(invocation -> {
      writeFromHandler("order-1");
      writeFromHandler("order-1");
      return null;
    }).when(inboxEventHandler).handle(any());

    int handledEvents = inboxProcessingService.processDueEvents();

    var event = findEvent(id);
    assertThat(handledEvents).isEqualTo(1);
    assertThat(event.status()).isEqualTo("PENDING");
    assertThat(event.attempts()).isEqualTo(1);
    assertThat(event.lastError()).contains("duplicate key");
    assertThat(countHandlerWrites()).isZero();
  }

  static Stream<Arguments> handlerFailures() {
    return Stream.of(
        Arguments.of("exception", (Supplier<Throwable>) () -> new IllegalStateException("handler broke")),
        Arguments.of("error", (Supplier<Throwable>) () -> new AssertionError("handler broke")),
        Arguments.of("NUL message", (Supplier<Throwable>) () -> new IllegalStateException("handler\0 broke")));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("handlerFailures")
  void retriesFailedEventAfterBackoff(String description, Supplier<Throwable> failure, CapturedOutput output) {
    long id = insertEvent("order-1");
    doAnswer(invocation -> {
      throw failure.get();
    }).when(inboxEventHandler).handle(any());

    var timeBeforePass = readDatabaseTime();
    int firstPass = inboxProcessingService.processDueEvents();
    int secondPass = inboxProcessingService.processDueEvents();

    var failedEvent = findEvent(id);
    assertThat(firstPass).isEqualTo(1);
    assertThat(secondPass).isZero();
    assertThat(failedEvent.status()).isEqualTo("PENDING");
    assertThat(failedEvent.attempts()).isEqualTo(1);
    assertThat(failedEvent.lastError()).contains("handler broke");
    assertThat(failedEvent.nextAttemptAt()).isAfter(timeBeforePass.plus(inboxProperties.initialBackoff()));
    assertThat(output).contains("WARN", failedEvent.eventId().toString(), "order-1");

    reset(inboxEventHandler);
    makeDue(id);
    inboxProcessingService.processDueEvents();

    var processedEvent = findEvent(id);
    assertThat(processedEvent.status()).isEqualTo("PROCESSED");
    assertThat(processedEvent.lastError()).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {RESET_FAILED_EVENT_SQL, SKIP_FAILED_EVENT_SQL})
  void failedEventBlocksItsAggregateUntilResolved(String resolvingSql, CapturedOutput output) {
    long failingId = insertEvent("order-1");
    long blockedId = insertEvent("order-1");
    long goodId = insertEvent("order-2");
    jdbcClient.sql("update inbox_event set attempts = :attempts where id = :id")
        .param("attempts", inboxProperties.maxAttempts() - 1)
        .param("id", failingId)
        .update();
    doAnswer(invocation -> {
      throw new IllegalStateException("handler broke");
    }).when(inboxEventHandler).handle(argThat(eventOf("order-1")));

    drainInbox();

    var failedEvent = findEvent(failingId);
    assertThat(failedEvent.status()).isEqualTo("FAILED");
    assertThat(failedEvent.attempts()).isEqualTo(inboxProperties.maxAttempts());
    assertThat(failedEvent.lastError()).contains("handler broke");
    assertThat(output).contains("ERROR", failedEvent.eventId().toString());
    assertThat(findEvent(blockedId).status()).isEqualTo("PENDING");
    assertThat(findEvent(goodId).status()).isEqualTo("PROCESSED");

    reset(inboxEventHandler);
    jdbcClient.sql(resolvingSql).param("id", failingId).update();
    drainInbox();

    assertThat(findEvent(failingId).status()).isEqualTo("PROCESSED");
    assertThat(findEvent(blockedId).status()).isEqualTo("PROCESSED");
  }

  @Test
  void schedulerStopsWhenTheOnlyDueRowIsLockedElsewhere() throws SQLException {
    long lockedId = insertEvent("order-1");
    long blockedId = insertEvent("order-1");
    var scheduler = new InboxPollingScheduler(inboxProcessingService);

    try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
      connection.setAutoCommit(false);
      statement.execute("select id from inbox_event where id = " + lockedId + " for update");

      assertTimeoutPreemptively(Duration.ofSeconds(15), scheduler::pollUntilNothingIsHandled);

      assertThat(findEvent(lockedId).status()).isEqualTo("PENDING");
      assertThat(findEvent(blockedId).status()).isEqualTo("PENDING");
      verify(inboxEventHandler, never()).handle(any());
      connection.rollback();
    }
  }

  @Test
  void recordingAFailureLeavesAProcessedRowUnchanged() {
    long id = insertEvent("order-1");
    inboxProcessingService.processDueEvents();

    boolean retryScheduled = inboxEventRepository.scheduleRetry(id, 0, "late failure", Duration.ofSeconds(5));
    boolean markedFailed = inboxEventRepository.markFailed(id, 0, "late failure");

    var event = findEvent(id);
    assertThat(retryScheduled).isFalse();
    assertThat(markedFailed).isFalse();
    assertThat(event.status()).isEqualTo("PROCESSED");
    assertThat(event.attempts()).isZero();
    assertThat(event.lastError()).isNull();
  }

  @Test
  void recordingAFailureRequiresTheClaimedAttempts() {
    long id = insertEvent("order-1");

    boolean retryScheduled = inboxEventRepository.scheduleRetry(id, 1, "stale failure", Duration.ofSeconds(5));

    assertThat(retryScheduled).isFalse();
    assertUntouched(id);
  }

  @Test
  void concurrentPollersProcessEachEventOnceInOrder() throws Exception {
    var expectedIds = insertInterleavedEvents(10, 20);
    var handledEvents = new ConcurrentLinkedQueue<InboxEvent>();
    doAnswer(invocation -> handledEvents.add(invocation.getArgument(0))).when(inboxEventHandler).handle(any());
    Callable<Boolean> poller = () -> {
      while (countUnprocessedEvents() > 0) {
        inboxProcessingService.processDueEvents();
      }
      return true;
    };

    try (var executor = Executors.newFixedThreadPool(4)) {
      var results = executor.invokeAll(List.of(poller, poller, poller, poller), 60, TimeUnit.SECONDS);
      for (var result : results) {
        assertThat(result.get()).isTrue();
      }
    }

    var handledIds = handledEvents.stream()
        .collect(Collectors.groupingBy(InboxEvent::aggregateId,
            Collectors.mapping(InboxEvent::id, Collectors.toList())));
    assertThat(handledIds).isEqualTo(expectedIds);
  }

  @Test
  void interruptDuringHandlingIsNotAnAttempt() {
    long id = insertEvent("order-1");
    long nextId = insertEvent("order-2");
    doAnswer(invocation -> {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted");
    }).when(inboxEventHandler).handle(any());

    int handledEvents = inboxProcessingService.processDueEvents();

    assertThat(Thread.interrupted()).isTrue();
    assertThat(handledEvents).isZero();
    assertUntouched(id);
    assertUntouched(nextId);
  }

  private ArgumentMatcher<InboxEvent> eventOf(String aggregateId) {
    return event -> event != null && aggregateId.equals(event.aggregateId());
  }

  private void assertUntouched(long id) {
    var event = findEvent(id);
    assertThat(event.status()).isEqualTo("PENDING");
    assertThat(event.attempts()).isZero();
    assertThat(event.lastError()).isNull();
  }

  private void drainInbox() {
    int handledEvents;
    do {
      handledEvents = inboxProcessingService.processDueEvents();
    } while (handledEvents > 0);
  }

  private void writeFromHandler(String aggregateId) {
    jdbcClient.sql("insert into handler_write (aggregate_id) values (:aggregateId)")
        .param("aggregateId", aggregateId)
        .update();
  }

  private long countHandlerWrites() {
    return jdbcClient.sql("select count(*) from handler_write").query(Long.class).single();
  }

  private Map<String, List<Long>> insertInterleavedEvents(int aggregates, int eventsPerAggregate) {
    for (int event = 0; event < eventsPerAggregate; event++) {
      for (int aggregate = 0; aggregate < aggregates; aggregate++) {
        insertEvent("order-" + aggregate);
      }
    }
    return jdbcClient.sql("select aggregate_id, id from inbox_event order by id")
        .query((resultSet, rowNumber) -> Map.entry(resultSet.getString("aggregate_id"), resultSet.getLong("id")))
        .list()
        .stream()
        .collect(Collectors.groupingBy(Map.Entry::getKey,
            Collectors.mapping(Map.Entry::getValue, Collectors.toList())));
  }

  private long insertEvent(String aggregateId) {
    return jdbcClient.sql("""
            insert into inbox_event (event_id, aggregate_id, event_type, payload)
            values (gen_random_uuid(), :aggregateId, 'OrderPlaced', '{"total": 10}')
            returning id
            """)
        .param("aggregateId", aggregateId)
        .query(Long.class)
        .single();
  }

  private void makeDue(long id) {
    jdbcClient.sql("update inbox_event set next_attempt_at = now() where id = :id")
        .param("id", id)
        .update();
  }

  private long countUnprocessedEvents() {
    return jdbcClient.sql("select count(*) from inbox_event where status <> 'PROCESSED'")
        .query(Long.class)
        .single();
  }

  private OffsetDateTime readDatabaseTime() {
    return jdbcClient.sql("select clock_timestamp()").query(OffsetDateTime.class).single();
  }

  private StoredEvent findEvent(long id) {
    return jdbcClient.sql("""
            select event_id, status, attempts, next_attempt_at, last_error, processed_at
            from inbox_event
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
      OffsetDateTime processedAt) {
  }

}
