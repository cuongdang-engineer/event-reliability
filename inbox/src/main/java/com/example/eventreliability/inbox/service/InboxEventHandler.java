package com.example.eventreliability.inbox.service;

import com.example.eventreliability.inbox.model.InboxEvent;

public interface InboxEventHandler {

  void handle(InboxEvent event);

}
