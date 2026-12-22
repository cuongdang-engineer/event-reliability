package com.example.replaypublisher.scheduler;

import com.example.replaypublisher.service.OutboxPublishingService;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class OutboxPollingScheduler {

  private final OutboxPublishingService outboxPublishingService;

  public OutboxPollingScheduler(OutboxPublishingService outboxPublishingService) {
    this.outboxPublishingService = outboxPublishingService;
  }

  @Scheduled(fixedDelayString = "${replay-publisher.outbox.poll-interval}")
  public void pollUntilNothingIsClaimed() {
    int claimedEvents;
    do {
      claimedEvents = outboxPublishingService.publishDueEvents();
    } while (claimedEvents > 0 && !Thread.currentThread().isInterrupted());
  }

}
