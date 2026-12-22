package com.example.eventreliability.scheduler;

import com.example.eventreliability.service.OutboxPublishingService;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxPollingSchedulerTests {

  private final OutboxPublishingService outboxPublishingService = mock(OutboxPublishingService.class);
  private final OutboxPollingScheduler outboxPollingScheduler = new OutboxPollingScheduler(outboxPublishingService);

  @AfterEach
  void clearInterruptFlag() {
    Thread.interrupted();
  }

  @Test
  void pollsAgainUntilNothingIsClaimed() {
    when(outboxPublishingService.publishDueEvents()).thenReturn(50, 1, 0);

    outboxPollingScheduler.pollUntilNothingIsClaimed();

    verify(outboxPublishingService, times(3)).publishDueEvents();
  }

  @Test
  void stopsPollingWhenInterrupted() {
    when(outboxPublishingService.publishDueEvents()).thenAnswer(invocation -> {
      Thread.currentThread().interrupt();
      return 1;
    });

    outboxPollingScheduler.pollUntilNothingIsClaimed();

    verify(outboxPublishingService).publishDueEvents();
    assertThat(Thread.currentThread().isInterrupted()).isTrue();
  }

}
