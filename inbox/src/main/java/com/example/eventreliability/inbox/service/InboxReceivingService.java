package com.example.eventreliability.inbox.service;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Set;

import com.example.eventreliability.inbox.repository.InboxEventRepository;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.stereotype.Service;

import static com.example.eventreliability.common.EventHeaders.EVENT_ID_HEADER;
import static com.example.eventreliability.common.EventHeaders.EVENT_TYPE_HEADER;

@Service
public class InboxReceivingService {

  private static final Set<String> REJECTED_CONTENT_SQL_STATE_CLASSES = Set.of("22", "23", "54");
  private static final int SQL_STATE_CLASS_LENGTH = 2;

  private final InboxEventRepository inboxEventRepository;

  public InboxReceivingService(InboxEventRepository inboxEventRepository) {
    this.inboxEventRepository = inboxEventRepository;
  }

  public void storeRecord(ConsumerRecord<byte[], byte[]> record) {
    var aggregateId = decodeRequired(record.key(), "key");
    var payload = decodeRequired(record.value(), "value");
    var eventId = readRequiredHeader(record, EVENT_ID_HEADER);
    var eventType = readRequiredHeader(record, EVENT_TYPE_HEADER);
    try {
      inboxEventRepository.storeEvent(eventId, aggregateId, eventType, payload);
    } catch (RuntimeException exception) {
      throw describeStoreFailure(exception);
    }
  }

  private String readRequiredHeader(ConsumerRecord<byte[], byte[]> record, String name) {
    Header header = record.headers().lastHeader(name);
    var value = header == null ? null : header.value();
    return decodeRequired(value, name + " header");
  }

  private String decodeRequired(byte[] bytes, String part) {
    if (bytes == null) {
      throw new UnusableRecordException("The " + part + " is missing");
    }
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private RuntimeException describeStoreFailure(RuntimeException exception) {
    var cause = NestedExceptionUtils.getMostSpecificCause(exception);
    var sqlState = cause instanceof SQLException sqlException ? sqlException.getSQLState() : null;
    if (isContentRejected(sqlState)) {
      return new UnusableRecordException("Postgres rejected the content with SQLSTATE " + sqlState);
    }
    return new InboxStoreException(
        "Could not store the record: " + cause.getClass().getName() + ", SQLSTATE " + sqlState);
  }

  private boolean isContentRejected(String sqlState) {
    return sqlState != null
        && REJECTED_CONTENT_SQL_STATE_CLASSES.contains(sqlState.substring(0, SQL_STATE_CLASS_LENGTH));
  }

}
