package com.example.eventreliability.inbox.scheduler;

import com.example.eventreliability.inbox.service.InboxProcessingService;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class InboxPollingScheduler {

  private final InboxProcessingService inboxProcessingService;

  public InboxPollingScheduler(InboxProcessingService inboxProcessingService) {
    this.inboxProcessingService = inboxProcessingService;
  }

  @Scheduled(fixedDelayString = "${event-reliability.inbox.poll-interval}")
  public void pollUntilNothingIsHandled() {
    int handledEvents;
    do {
      handledEvents = inboxProcessingService.processDueEvents();
    } while (handledEvents > 0 && !Thread.currentThread().isInterrupted());
  }

}
