package com.example.eventreliability.inbox;

import com.example.eventreliability.inbox.config.EventReliabilityInboxProperties;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.ConsumerFactory;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfiguration {

  private static final int TOPIC_PARTITIONS = 3;
  private static final int DEAD_LETTER_TOPIC_PARTITIONS = 1;

  @Bean
  @ServiceConnection
  PostgreSQLContainer postgresContainer() {
    return new PostgreSQLContainer("postgres:17-alpine");
  }

  @Bean
  @ServiceConnection
  ConfluentKafkaContainer kafkaContainer() {
    return new ConfluentKafkaContainer("confluentinc/cp-kafka:8.2.0");
  }

  @Bean
  NewTopic inboxTopic(EventReliabilityInboxProperties inboxProperties) {
    return new NewTopic(inboxProperties.topic(), TOPIC_PARTITIONS, (short) 1);
  }

  @Bean
  NewTopic deadLetterTopic(EventReliabilityInboxProperties inboxProperties) {
    return new NewTopic(inboxProperties.topic() + ".DLT", DEAD_LETTER_TOPIC_PARTITIONS, (short) 1);
  }

  @Bean
  DeadLetterTopicReader deadLetterTopicReader(
      ConsumerFactory<byte[], byte[]> consumerFactory, EventReliabilityInboxProperties inboxProperties) {
    return new DeadLetterTopicReader(consumerFactory, inboxProperties.topic() + ".DLT");
  }

}
