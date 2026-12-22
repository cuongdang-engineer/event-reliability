package com.example.eventreliability.scheduler;

import java.time.Duration;
import java.util.ArrayList;

import com.example.eventreliability.OutboxTopicReader;
import com.example.eventreliability.TestcontainersConfiguration;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
class OutboxPollingEndToEndTests {

  @Autowired
  private JdbcClient jdbcClient;

  @Autowired
  private OutboxTopicReader outboxTopicReader;

  @Test
  void schedulerPublishesInsertedRow() {
    outboxTopicReader.skipExistingRecords();
    jdbcClient.sql("""
        insert into outbox_event (aggregate_id, event_type, payload)
        values ('scheduled-order', 'OrderPlaced', '{"total": 10}')
        """).update();

    var records = new ArrayList<ConsumerRecord<String, String>>();
    await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
      records.addAll(outboxTopicReader.readNewRecords());
      assertThat(records).extracting(ConsumerRecord::key).containsExactly("scheduled-order");
    });
  }

}
