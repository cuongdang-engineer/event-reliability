package com.example.replaypublisher;

import com.example.replaypublisher.config.ReplayPublisherOutboxProperties;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.ConsumerFactory;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfiguration {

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
  NewTopic outboxTopic(ReplayPublisherOutboxProperties outboxProperties) {
    return new NewTopic(outboxProperties.topic(), 3, (short) 1);
  }

  @Bean
  OutboxTopicReader outboxTopicReader(
      ConsumerFactory<String, String> consumerFactory, ReplayPublisherOutboxProperties outboxProperties) {
    return new OutboxTopicReader(consumerFactory, outboxProperties.topic());
  }

}
