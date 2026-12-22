package com.example.eventreliability.inbox.listener;

import java.time.Duration;

import com.example.eventreliability.inbox.service.UnusableRecordException;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.listener.RetryListener;

public class InboxRetryListener implements RetryListener {

  private static final Logger log = LoggerFactory.getLogger(InboxRetryListener.class);

  private final Duration retryInterval;

  public InboxRetryListener(Duration retryInterval) {
    this.retryInterval = retryInterval;
  }

  @Override
  public void failedDelivery(ConsumerRecord<?, ?> record, Exception exception, int deliveryAttempt) {
    var cause = NestedExceptionUtils.getMostSpecificCause(exception);
    if (!(cause instanceof UnusableRecordException)) {
      log.warn("Will retry record of topic {}, partition {}, offset {}: {}",
          record.topic(), record.partition(), record.offset(), cause.getMessage());
    }
  }

  @Override
  public void recovered(ConsumerRecord<?, ?> record, Exception exception) {
    var reason = NestedExceptionUtils.getMostSpecificCause(exception).getMessage();
    log.warn("Sent record of topic {}, partition {}, offset {} to the dead-letter topic: {}",
        record.topic(), record.partition(), record.offset(), reason);
  }

  @Override
  public void recoveryFailed(ConsumerRecord<?, ?> record, Exception original, Exception failure) {
    log.warn("Could not send record of topic {}, partition {}, offset {} to the dead-letter topic",
        record.topic(), record.partition(), record.offset());
    waitBeforeNextDelivery();
  }

  private void waitBeforeNextDelivery() {
    try {
      Thread.sleep(retryInterval);
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
    }
  }

}
