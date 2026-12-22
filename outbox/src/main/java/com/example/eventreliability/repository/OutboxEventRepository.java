package com.example.eventreliability.repository;

import java.time.Duration;
import java.util.List;

import com.example.eventreliability.model.OutboxEvent;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class OutboxEventRepository {

  private static final String CLAIM_DUE_EVENTS_SQL = """
      select id, event_id, aggregate_id, event_type, payload, attempts
      from outbox_event candidate
      where status = 'PENDING'
        and next_attempt_at <= now()
        and not exists (
          select 1
          from outbox_event earlier
          where earlier.aggregate_id = candidate.aggregate_id
            and earlier.id < candidate.id
            and earlier.status <> 'PUBLISHED'
        )
      order by id
      limit :batchSize
      for update skip locked
      """;

  private static final String MARK_PUBLISHED_SQL = """
      update outbox_event
      set status = 'PUBLISHED', published_at = clock_timestamp(), last_error = null
      where id = :id
      """;

  private static final String SCHEDULE_RETRY_SQL = """
      update outbox_event
      set attempts = attempts + 1,
          last_error = :lastError,
          next_attempt_at = clock_timestamp() + :backoffMillis * interval '1 millisecond'
      where id = :id
      """;

  private static final String MARK_FAILED_SQL = """
      update outbox_event
      set status = 'FAILED', attempts = attempts + 1, last_error = :lastError
      where id = :id
      """;

  private final JdbcClient jdbcClient;

  public OutboxEventRepository(JdbcClient jdbcClient) {
    this.jdbcClient = jdbcClient;
  }

  public List<OutboxEvent> claimDueEvents(int batchSize) {
    return jdbcClient.sql(CLAIM_DUE_EVENTS_SQL)
        .param("batchSize", batchSize)
        .query(OutboxEvent.class)
        .list();
  }

  public void markPublished(long id) {
    jdbcClient.sql(MARK_PUBLISHED_SQL)
        .param("id", id)
        .update();
  }

  public void scheduleRetry(long id, String lastError, Duration backoff) {
    jdbcClient.sql(SCHEDULE_RETRY_SQL)
        .param("id", id)
        .param("lastError", lastError)
        .param("backoffMillis", backoff.toMillis())
        .update();
  }

  public void markFailed(long id, String lastError) {
    jdbcClient.sql(MARK_FAILED_SQL)
        .param("id", id)
        .param("lastError", lastError)
        .update();
  }

}
