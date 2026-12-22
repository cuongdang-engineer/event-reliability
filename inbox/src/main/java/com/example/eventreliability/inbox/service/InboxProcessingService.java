package com.example.eventreliability.inbox.service;

import java.util.concurrent.atomic.AtomicReference;

import com.example.eventreliability.common.RetryBackoffCalculator;
import com.example.eventreliability.inbox.config.EventReliabilityInboxProperties;
import com.example.eventreliability.inbox.model.InboxEvent;
import com.example.eventreliability.inbox.repository.InboxEventRepository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class InboxProcessingService {

  private static final Logger log = LoggerFactory.getLogger(InboxProcessingService.class);

  private final InboxEventRepository inboxEventRepository;
  private final InboxEventHandler inboxEventHandler;
  private final TransactionTemplate transactionTemplate;
  private final RetryBackoffCalculator retryBackoffCalculator;
  private final EventReliabilityInboxProperties inboxProperties;

  public InboxProcessingService(
      InboxEventRepository inboxEventRepository,
      InboxEventHandler inboxEventHandler,
      TransactionTemplate transactionTemplate,
      RetryBackoffCalculator retryBackoffCalculator,
      EventReliabilityInboxProperties inboxProperties) {
    this.inboxEventRepository = inboxEventRepository;
    this.inboxEventHandler = inboxEventHandler;
    this.transactionTemplate = transactionTemplate;
    this.retryBackoffCalculator = retryBackoffCalculator;
    this.inboxProperties = inboxProperties;
  }

  public int processDueEvents() {
    int handledEvents = 0;
    for (long id : inboxEventRepository.findDueEventIds(inboxProperties.batchSize())) {
      if (Thread.currentThread().isInterrupted()) {
        break;
      }
      if (processEvent(id)) {
        handledEvents++;
      }
    }
    return handledEvents;
  }

  private boolean processEvent(long id) {
    var lockedEvent = new AtomicReference<InboxEvent>();
    try {
      transactionTemplate.executeWithoutResult(status ->
          inboxEventRepository.lockDueEvent(id).ifPresent(event -> {
            lockedEvent.set(event);
            inboxEventHandler.handle(event);
            inboxEventRepository.markProcessed(event.id());
          }));
    } catch (Throwable failure) {
      var event = lockedEvent.get();
      if (event == null) {
        throw failure;
      }
      if (Thread.currentThread().isInterrupted()) {
        return false;
      }
      recordFailure(event, NestedExceptionUtils.getMostSpecificCause(failure));
    }
    return lockedEvent.get() != null;
  }

  private void recordFailure(InboxEvent event, Throwable cause) {
    int failedAttempts = event.attempts() + 1;
    int maxAttempts = inboxProperties.maxAttempts();
    log.warn("Attempt {} of {} to process event {} of aggregate {} failed",
        failedAttempts, maxAttempts, event.eventId(), event.aggregateId(), cause);
    var lastError = cause.toString().replace("\0", "");
    if (failedAttempts < maxAttempts) {
      var backoff = retryBackoffCalculator.calculateBackoff(failedAttempts);
      inboxEventRepository.scheduleRetry(event.id(), event.attempts(), lastError, backoff);
      return;
    }
    if (inboxEventRepository.markFailed(event.id(), event.attempts(), lastError)) {
      log.error("Event {} of aggregate {} is now FAILED and blocks later events of its aggregate",
          event.eventId(), event.aggregateId());
    }
  }

}
