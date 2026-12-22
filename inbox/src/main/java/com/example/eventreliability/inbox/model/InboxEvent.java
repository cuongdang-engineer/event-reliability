package com.example.eventreliability.inbox.model;

import java.util.UUID;

public record InboxEvent(
    long id,
    UUID eventId,
    String aggregateId,
    String eventType,
    String payload,
    int attempts) {
}
