package com.example.eventreliability.inbox.listener;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import com.example.eventreliability.inbox.AbstractInboxIntegrationTest;
import com.example.eventreliability.inbox.DeadLetterTopicReader;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentMatcher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.kafka.core.KafkaAdmin;

import static com.example.eventreliability.inbox.TestRecords.buildRecord;
import static com.example.eventreliability.inbox.TestRecords.buildValidRecord;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(OutputCaptureExtension.class)
class InboxReceivingTests extends AbstractInboxIntegrationTest {

  private static final String PAYLOAD = "{\"secret\": \"hidden-value\"}";

  @Autowired
  private DeadLetterTopicReader deadLetterTopicReader;

  @Autowired
  private KafkaAdmin kafkaAdmin;

  @BeforeEach
  void skipEarlierDeadLetters() {
    deadLetterTopicReader.skipExistingRecords();
  }

  static Stream<Arguments> unusableRecords() {
    var eventId = UUID.randomUUID().toString();
    return Stream.of(
        Arguments.of("missing key", buildRecord(null, PAYLOAD, eventId, "OrderPlaced")),
        Arguments.of("null value", buildRecord("order-1", null, eventId, "OrderPlaced")),
        Arguments.of("missing event-id", buildRecord("order-1", PAYLOAD, null, "OrderPlaced")),
        Arguments.of("missing event-type", buildRecord("order-1", PAYLOAD, eventId, null)),
        Arguments.of("non-UUID event-id", buildRecord("order-1", PAYLOAD, "hidden-value", "OrderPlaced")),
        Arguments.of("non-JSON value", buildRecord("order-1", "hidden-value {", eventId, "OrderPlaced")),
        Arguments.of("too long key", buildRecord("k".repeat(256), PAYLOAD, eventId, "OrderPlaced")));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("unusableRecords")
  void unusableRecordIsDeadLetteredAndTheNextOneIsStored(
      String description, ProducerRecord<Object, Object> unusableRecord, CapturedOutput output) {
    var offset = kafkaTemplate.send(unusableRecord).join().getRecordMetadata().offset();
    kafkaTemplate.send(buildValidRecord("next-order")).join();

    awaitStored("next-order");

    var deadLetters = deadLetterTopicReader.readNewRecords();
    assertThat(deadLetters).hasSize(1);
    var deadLetter = deadLetters.getFirst();
    assertThat(deadLetter.key()).isEqualTo((byte[]) unusableRecord.key());
    assertThat(deadLetter.value()).isEqualTo((byte[]) unusableRecord.value());
    assertThat(deadLetter.headers()).containsAll(unusableRecord.headers());
    assertThat(deadLetter.headers().lastHeader("kafka_dlt-exception-stacktrace")).isNull();
    assertThat(readStoredAggregates()).containsExactly("next-order");
    assertThat(output)
        .contains("Sent record of topic outbox-events, partition 0, offset " + offset)
        .doesNotContain("hidden-value");
  }

  @Test
  void contentThatExceedsAPostgresLimitIsDeadLettered(CapturedOutput output) {
    var deeplyNestedPayload = "[".repeat(100_000) + "]".repeat(100_000);

    kafkaTemplate.send(buildRecord("order-1", deeplyNestedPayload, UUID.randomUUID().toString(), "OrderPlaced"))
        .join();

    var deadLetters = awaitDeadLetters();
    assertThat(deadLetters).hasSize(1);
    assertThat(new String(deadLetters.getFirst().value(), StandardCharsets.UTF_8)).isEqualTo(deeplyNestedPayload);
    assertThat(output).contains("SQLSTATE 54").doesNotContain("[[[[[");
  }

  @Test
  void connectionFailureIsRetriedAndNeverDeadLettered(CapturedOutput output) {
    var partition = new TopicPartition("outbox-events", 0);
    var earlierOffset = kafkaTemplate.send(buildValidRecord("earlier-order")).join().getRecordMetadata().offset();
    await().atMost(Duration.ofSeconds(30))
        .untilAsserted(() -> assertThat(readCommittedOffset(partition)).isEqualTo(earlierOffset + 1));
    var calls = new AtomicInteger();
    var committedOffsetsWhileFailing = new CopyOnWriteArrayList<Long>();
    doAnswer(invocation -> {
      if (calls.incrementAndGet() <= 12) {
        committedOffsetsWhileFailing.add(readCommittedOffset(partition));
        throw new CannotGetJdbcConnectionException("database down");
      }
      return invocation.callRealMethod();
    }).when(inboxEventRepository).storeEvent(anyString(), eq("order-1"), anyString(), anyString());

    kafkaTemplate.send(buildRecord("order-1", PAYLOAD, UUID.randomUUID().toString(), "OrderPlaced")).join();

    awaitStored("order-1");
    assertThat(committedOffsetsWhileFailing).hasSize(12).containsOnly(earlierOffset + 1);
    assertThat(deadLetterTopicReader.readNewRecords()).isEmpty();
    await().atMost(Duration.ofSeconds(30))
        .untilAsserted(() -> assertThat(readCommittedOffset(partition)).isEqualTo(earlierOffset + 2));
    assertThat(output)
        .contains("Will retry record of topic outbox-events, partition 0, offset " + (earlierOffset + 1))
        .contains("CannotGetJdbcConnectionException")
        .doesNotContain("hidden-value");
  }

  @Test
  void failedDeadLetterSendIsTriedAgain() {
    doReturn(CompletableFuture.failedFuture(new TimeoutException("broker down")))
        .doReturn(CompletableFuture.failedFuture(new TimeoutException("broker down")))
        .doCallRealMethod()
        .when(kafkaTemplate).send(deadLetterRecord());

    kafkaTemplate.send(buildRecord("order-1", "not json", UUID.randomUUID().toString(), "OrderPlaced")).join();

    var deadLetters = awaitDeadLetters();
    assertThat(deadLetters).hasSize(1);
    verify(kafkaTemplate, times(3)).send(deadLetterRecord());
  }

  private ProducerRecord<Object, Object> deadLetterRecord() {
    ArgumentMatcher<ProducerRecord<Object, Object>> isDeadLetter =
        record -> record != null && record.topic().endsWith(".DLT");
    return argThat(isDeadLetter);
  }

  private List<ConsumerRecord<byte[], byte[]>> awaitDeadLetters() {
    var deadLetters = new ArrayList<ConsumerRecord<byte[], byte[]>>();
    await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
      deadLetters.addAll(deadLetterTopicReader.readNewRecords());
      assertThat(deadLetters).isNotEmpty();
    });
    return deadLetters;
  }

  private void awaitStored(String aggregateId) {
    await().atMost(Duration.ofSeconds(60))
        .untilAsserted(() -> assertThat(readStoredAggregates()).contains(aggregateId));
  }

  private List<String> readStoredAggregates() {
    return jdbcClient.sql("select aggregate_id from inbox_event order by id").query(String.class).list();
  }

  private long readCommittedOffset(TopicPartition partition) throws Exception {
    try (var admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
      var offsets = admin.listConsumerGroupOffsets("event-reliability-inbox")
          .partitionsToOffsetAndMetadata()
          .get();
      var offset = offsets.get(partition);
      return offset == null ? 0 : offset.offset();
    }
  }

}
