package com.example.eventreliability.inbox.config;

import java.util.Map;

import com.example.eventreliability.common.RetryBackoffCalculator;
import com.example.eventreliability.inbox.listener.InboxRetryListener;
import com.example.eventreliability.inbox.service.UnusableRecordException;

import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.util.backoff.FixedBackOff;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableConfigurationProperties(EventReliabilityInboxProperties.class)
public class InboxConfig {

  private static final String DEAD_LETTER_TOPIC_SUFFIX = ".DLT";
  private static final int PARTITION_CHOSEN_BY_PRODUCER = -1;

  @Bean
  RetryBackoffCalculator retryBackoffCalculator(EventReliabilityInboxProperties inboxProperties) {
    return new RetryBackoffCalculator(inboxProperties.initialBackoff(), inboxProperties.maxBackoff());
  }

  @Bean
  ProducerListener<Object, Object> silentProducerListener() {
    return new ProducerListener<>() {
    };
  }

  @Bean
  DefaultErrorHandler inboxErrorHandler(
      KafkaOperations<Object, Object> kafkaOperations, EventReliabilityInboxProperties inboxProperties) {
    var recoverer = new DeadLetterPublishingRecoverer(kafkaOperations, (record, exception) ->
        new TopicPartition(record.topic() + DEAD_LETTER_TOPIC_SUFFIX, PARTITION_CHOSEN_BY_PRODUCER));
    recoverer.excludeHeader(HeadersToAdd.EX_STACKTRACE);
    var storeRetryInterval = inboxProperties.storeRetryInterval();
    var unlimitedRetries = new FixedBackOff(storeRetryInterval.toMillis(), FixedBackOff.UNLIMITED_ATTEMPTS);
    var errorHandler = new DefaultErrorHandler(recoverer, unlimitedRetries);
    errorHandler.setClassifications(Map.of(UnusableRecordException.class, false), true);
    errorHandler.setRetryListeners(new InboxRetryListener(storeRetryInterval));
    return errorHandler;
  }

}
