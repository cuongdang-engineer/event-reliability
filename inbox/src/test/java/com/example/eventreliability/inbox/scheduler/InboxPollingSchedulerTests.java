package com.example.eventreliability.inbox.scheduler;

import com.example.eventreliability.inbox.service.InboxProcessingService;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class InboxPollingSchedulerTests {

  private final InboxProcessingService inboxProcessingService = mock(InboxProcessingService.class);
  private final InboxPollingScheduler inboxPollingScheduler = new InboxPollingScheduler(inboxProcessingService);

  @AfterEach
  void clearInterruptFlag() {
    Thread.interrupted();
  }

  @Test
  void pollsAgainUntilNothingIsHandled() {
    when(inboxProcessingService.processDueEvents()).thenReturn(50, 1, 0);

    inboxPollingScheduler.pollUntilNothingIsHandled();

    verify(inboxProcessingService, times(3)).processDueEvents();
  }

  @Test
  void stopsPollingWhenInterrupted() {
    when(inboxProcessingService.processDueEvents()).thenAnswer(invocation -> {
      Thread.currentThread().interrupt();
      return 1;
    });

    inboxPollingScheduler.pollUntilNothingIsHandled();

    verify(inboxProcessingService).processDueEvents();
    assertThat(Thread.currentThread().isInterrupted()).isTrue();
  }

}
