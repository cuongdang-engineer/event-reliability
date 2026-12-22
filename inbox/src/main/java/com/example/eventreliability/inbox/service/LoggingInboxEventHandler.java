package com.example.eventreliability.inbox.service;

import com.example.eventreliability.inbox.model.InboxEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class LoggingInboxEventHandler implements InboxEventHandler {

  private static final Logger log = LoggerFactory.getLogger(LoggingInboxEventHandler.class);

  @Override
  public void handle(InboxEvent event) {
    log.info("Handling event {} of aggregate {} with type {}",
        event.eventId(), event.aggregateId(), event.eventType());
  }

}
