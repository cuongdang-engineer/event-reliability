package com.example.eventreliability.service;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import com.example.eventreliability.common.RetryBackoffCalculator;
import com.example.eventreliability.config.EventReliabilityOutboxProperties;
import com.example.eventreliability.model.OutboxEvent;
import com.example.eventreliability.repository.OutboxEventRepository;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;

import static com.example.eventreliability.common.EventHeaders.EVENT_ID_HEADER;
import static com.example.eventreliability.common.EventHeaders.EVENT_TYPE_HEADER;

@Service
public class OutboxPublishingService {

  private static final Logger log = LoggerFactory.getLogger(OutboxPublishingService.class);

  private final OutboxEventRepository outboxEventRepository;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final RetryBackoffCalculator retryBackoffCalculator;
  private final EventReliabilityOutboxProperties outboxProperties;

  public OutboxPublishingService(
      OutboxEventRepository outboxEventRepository,
      KafkaTemplate<String, String> kafkaTemplate,
      RetryBackoffCalculator retryBackoffCalculator,
      EventReliabilityOutboxProperties outboxProperties) {
    this.outboxEventRepository = outboxEventRepository;
    this.kafkaTemplate = kafkaTemplate;
    this.retryBackoffCalculator = retryBackoffCalculator;
    this.outboxProperties = outboxProperties;
  }

  @Transactional
  public int publishDueEvents() {
    var events = outboxEventRepository.claimDueEvents(outboxProperties.batchSize());
    var sends = events.stream().map(this::startSend).toList();
    awaitCompletion(sends);
    if (Thread.currentThread().isInterrupted()) {
      TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
      return events.size();
    }
    sends.forEach(send -> recordResult(send.join()));
    return events.size();
  }

  private CompletableFuture<SendOutcome> startSend(OutboxEvent event) {
    try {
      return kafkaTemplate.send(buildRecord(event))
          .handle((result, failure) -> new SendOutcome(event, failure));
    } catch (RuntimeException exception) {
      return CompletableFuture.completedFuture(new SendOutcome(event, exception));
    }
  }

  private ProducerRecord<String, String> buildRecord(OutboxEvent event) {
    var record = new ProducerRecord<String, String>(outboxProperties.topic(), event.aggregateId(), event.payload());
    record.headers()
        .add(EVENT_ID_HEADER, event.eventId().toString().getBytes(StandardCharsets.UTF_8))
        .add(EVENT_TYPE_HEADER, event.eventType().getBytes(StandardCharsets.UTF_8));
    return record;
  }

  private void awaitCompletion(List<CompletableFuture<SendOutcome>> sends) {
    try {
      CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).get();
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
    } catch (ExecutionException exception) {
      throw new IllegalStateException("A send outcome could not be built", exception);
    }
  }

  private void recordResult(SendOutcome outcome) {
    var event = outcome.event();
    if (outcome.failure() == null) {
      outboxEventRepository.markPublished(event.id());
      return;
    }
    recordFailure(event, NestedExceptionUtils.getMostSpecificCause(outcome.failure()));
  }

  private void recordFailure(OutboxEvent event, Throwable cause) {
    int failedAttempts = event.attempts() + 1;
    int maxAttempts = outboxProperties.maxAttempts();
    log.warn("Attempt {} of {} to publish event {} of aggregate {} failed",
        failedAttempts, maxAttempts, event.eventId(), event.aggregateId(), cause);
    if (failedAttempts < maxAttempts) {
      var backoff = retryBackoffCalculator.calculateBackoff(failedAttempts);
      outboxEventRepository.scheduleRetry(event.id(), cause.toString(), backoff);
      return;
    }
    outboxEventRepository.markFailed(event.id(), cause.toString());
    log.error("Event {} of aggregate {} is now FAILED and blocks later events of its aggregate",
        event.eventId(), event.aggregateId());
  }

  private record SendOutcome(OutboxEvent event, Throwable failure) {
  }

}
