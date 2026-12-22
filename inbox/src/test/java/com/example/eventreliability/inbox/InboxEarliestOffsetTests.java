package com.example.eventreliability.inbox;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.annotation.DirtiesContext;

import static com.example.eventreliability.inbox.TestRecords.buildValidRecord;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = "spring.kafka.listener.auto-startup=false")
@Import(TestcontainersConfiguration.class)
@DirtiesContext
class InboxEarliestOffsetTests {

  @Autowired
  private JdbcClient jdbcClient;

  @Autowired
  private KafkaTemplate<Object, Object> kafkaTemplate;

  @Autowired
  private KafkaListenerEndpointRegistry listenerRegistry;

  @Test
  void recordSentBeforeTheFirstStartIsReceived() {
    kafkaTemplate.send(buildValidRecord("early-order")).join();
    assertThat(listenerRegistry.getListenerContainers()).noneMatch(MessageListenerContainer::isRunning);

    listenerRegistry.getListenerContainers().forEach(MessageListenerContainer::start);

    await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(jdbcClient
        .sql("select aggregate_id from inbox_event")
        .query(String.class)
        .list()).containsExactly("early-order"));
  }

}
