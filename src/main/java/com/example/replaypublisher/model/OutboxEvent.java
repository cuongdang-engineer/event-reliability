package com.example.replaypublisher.model;

import java.util.UUID;

public record OutboxEvent(
    long id,
    UUID eventId,
    String aggregateId,
    String eventType,
    String payload,
    int attempts) {
}
