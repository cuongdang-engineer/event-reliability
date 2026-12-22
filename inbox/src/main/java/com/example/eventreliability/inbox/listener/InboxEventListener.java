package com.example.eventreliability.inbox.listener;

import com.example.eventreliability.inbox.service.InboxReceivingService;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class InboxEventListener {

  private final InboxReceivingService inboxReceivingService;

  public InboxEventListener(InboxReceivingService inboxReceivingService) {
    this.inboxReceivingService = inboxReceivingService;
  }

  @KafkaListener(topics = "${event-reliability.inbox.topic}")
  public void receive(ConsumerRecord<byte[], byte[]> record) {
    inboxReceivingService.storeRecord(record);
  }

}
