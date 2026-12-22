package com.example.eventreliability.inbox.repository;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

import com.example.eventreliability.inbox.model.InboxEvent;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class InboxEventRepository {

  private static final String STORE_EVENT_SQL = """
      insert into inbox_event (event_id, aggregate_id, event_type, payload)
      values (cast(:eventId as uuid), :aggregateId, :eventType, cast(:payload as jsonb))
      on conflict (event_id) do nothing
      """;

  private static final String DUE_CONDITION = """
      status = 'PENDING'
        and next_attempt_at <= now()
        and not exists (
          select 1
          from inbox_event earlier
          where earlier.aggregate_id = candidate.aggregate_id
            and earlier.id < candidate.id
            and earlier.status <> 'PROCESSED'
        )
      """;

  private static final String FIND_DUE_EVENT_IDS_SQL = """
      select id
      from inbox_event candidate
      where %s
      order by id
      limit :batchSize
      """.formatted(DUE_CONDITION);

  private static final String LOCK_DUE_EVENT_SQL = """
      select id, event_id, aggregate_id, event_type, payload, attempts
      from inbox_event candidate
      where id = :id
        and %s
      for update skip locked
      """.formatted(DUE_CONDITION);

  private static final String MARK_PROCESSED_SQL = """
      update inbox_event
      set status = 'PROCESSED', processed_at = clock_timestamp(), last_error = null
      where id = :id
      """;

  private static final String SCHEDULE_RETRY_SQL = """
      update inbox_event
      set attempts = attempts + 1,
          last_error = :lastError,
          next_attempt_at = clock_timestamp() + :backoffMillis * interval '1 millisecond'
      where id = :id and status = 'PENDING' and attempts = :attempts
      """;

  private static final String MARK_FAILED_SQL = """
      update inbox_event
      set status = 'FAILED', attempts = attempts + 1, last_error = :lastError
      where id = :id and status = 'PENDING' and attempts = :attempts
      """;

  private final JdbcClient jdbcClient;

  public InboxEventRepository(JdbcClient jdbcClient) {
    this.jdbcClient = jdbcClient;
  }

  public void storeEvent(String eventId, String aggregateId, String eventType, String payload) {
    jdbcClient.sql(STORE_EVENT_SQL)
        .param("eventId", eventId)
        .param("aggregateId", aggregateId)
        .param("eventType", eventType)
        .param("payload", payload)
        .update();
  }

  public List<Long> findDueEventIds(int batchSize) {
    return jdbcClient.sql(FIND_DUE_EVENT_IDS_SQL)
        .param("batchSize", batchSize)
        .query(Long.class)
        .list();
  }

  public Optional<InboxEvent> lockDueEvent(long id) {
    return jdbcClient.sql(LOCK_DUE_EVENT_SQL)
        .param("id", id)
        .query(InboxEvent.class)
        .optional();
  }

  public void markProcessed(long id) {
    jdbcClient.sql(MARK_PROCESSED_SQL)
        .param("id", id)
        .update();
  }

  public boolean scheduleRetry(long id, int attempts, String lastError, Duration backoff) {
    int updatedRows = jdbcClient.sql(SCHEDULE_RETRY_SQL)
        .param("id", id)
        .param("attempts", attempts)
        .param("lastError", lastError)
        .param("backoffMillis", backoff.toMillis())
        .update();
    return updatedRows == 1;
  }

  public boolean markFailed(long id, int attempts, String lastError) {
    int updatedRows = jdbcClient.sql(MARK_FAILED_SQL)
        .param("id", id)
        .param("attempts", attempts)
        .param("lastError", lastError)
        .update();
    return updatedRows == 1;
  }

}
