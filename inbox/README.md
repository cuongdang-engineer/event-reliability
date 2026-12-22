# inbox

Consumes events from one Kafka topic, stores them in a Postgres table and
processes them. A repeated `event-id` is stored once. Several instances can
receive and process at once.

## Before the first run

Create these; the service creates none of them:

- the database, by default `event_reliability_inbox`, separate from the outbox's
- the topic, by default `outbox-events`
- the dead-letter topic, named after the topic with `.DLT` added, by default
  `outbox-events.DLT`

The `.DLT` topic must exist and accept records slightly larger than the source
topic does, because a dead-lettered record carries extra headers. For example,
give it a higher `max.message.bytes`. It may have a different number of
partitions. Until a dead-letter send succeeds, the partition of that record waits.

The service's own producer also limits the size of a dead-letter record:
`inbox/src/main/resources/application.yaml` sets
`spring.kafka.producer.properties.max.request.size` to `2097152` (2 MB). An
unusable record near or above that size, counting its key, value and headers,
can never be dead-lettered, whatever the `.DLT` topic accepts, so its partition
waits. If the source topic accepts records that large, raise this setting as well
as the `.DLT` topic's limit.

The service creates the table with a Flyway migration, so the database must be
reachable at startup.

## Run

From the repository root:

```sh
DB_USER=postgres DB_PASSWORD=secret ./gradlew :inbox:bootRun
```

The service listens on port 8081, and the build puts its jar under
`inbox/build/libs/`.

## Configuration

Environment variables:

| Variable | Default |
| --- | --- |
| `DB_URL` | `jdbc:postgresql://localhost:5432/event_reliability_inbox` |
| `DB_USER` | empty |
| `DB_PASSWORD` | empty |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |

Properties in `inbox/src/main/resources/application.yaml`, with the prefix
`event-reliability.inbox`. An invalid value stops the service at startup.

| Property | Default | Meaning | Allowed values |
| --- | --- | --- | --- |
| `topic` | `outbox-events` | Topic to consume | not blank |
| `poll-interval` | `1s` | Wait after a pass that handled nothing | positive |
| `batch-size` | `50` | Most due events looked up by one pass | at least 1 |
| `max-attempts` | `10` | Failed attempts before an event becomes `FAILED` | at least 1 |
| `initial-backoff` | `5s` | Wait after the first failure; doubles after each further one | positive |
| `max-backoff` | `10m` | Longest wait between attempts | at least `initial-backoff` |
| `store-retry-interval` | `5s` | Wait before trying again to store or dead-letter a record | positive, at most `1m` |

The consumer group is `event-reliability-inbox`. A new group starts from the
oldest record of the topic.

## The inbox table

`inbox_event` is created by
`inbox/src/main/resources/db/migration/V1__create_inbox_event.sql`.

| Column | Meaning |
| --- | --- |
| `id` | Generated; arrival order |
| `event_id` | UUID from the `event-id` header; unique |
| `aggregate_id` | The record key |
| `event_type` | The `event-type` header |
| `payload` | The record value, as `jsonb` |
| `status` | `PENDING`, `PROCESSED` or `FAILED` |
| `attempts` | Number of failed attempts |
| `next_attempt_at` | Earliest time of the next attempt |
| `last_error` | Cause of the last failure |
| `received_at` | When the row was inserted |
| `processed_at` | When the event was processed |

Processed rows are kept; the service never deletes them. Keeping them is what
makes a repeated `event-id` recognisable.

## Receiving

Each record is stored in its own transaction, and its offset is committed only
after the row is committed.

A record is unusable when:

- the key, the value, the `event-id` header or the `event-type` header is missing
- Postgres rejects its content (SQLSTATE class 22, 23 or 54), for example a value
  that is not JSON, an `event-id` that is not a UUID, or text that is too long

An unusable record is published to the `.DLT` topic with its original key, value
and headers, and logged with topic, partition, offset and reason. The consumer
then continues. Nothing consumes the `.DLT` topic.

Any other failure, such as an unreachable database, is retried every
`store-retry-interval` without limit. Such a record never goes to the `.DLT`
topic.

## Handling

The service calls `InboxEventHandler` once per event, in a transaction that also
marks the row `PROCESSED`. The only implementation, `LoggingInboxEventHandler`,
logs the event. Real logic replaces `LoggingInboxEventHandler`.

Writes that a handler makes to the inbox database commit or roll back together
with the row. Effects of a handler outside the inbox database, such as HTTP calls
or Kafka sends, can happen more than once, so they must tolerate repetition.

## Ordering

Events with the same `aggregate_id` are processed one at a time, in `id` order,
which is the order of arrival. Different aggregates do not wait for each other.

A dead-lettered event is not in the table, so it does not hold back later events
of its aggregate.

## Failures

When a handler or the commit fails, the event is retried with a growing delay.
After `max-attempts` failures it becomes `FAILED`, with the cause in
`last_error`. A `FAILED` event blocks the later events of its aggregate, and no
others, until someone resolves it.

Find the failed events:

```sql
select id, event_id, aggregate_id, event_type, attempts, last_error
from inbox_event
where status = 'FAILED'
order by id;
```

After fixing the cause, reset an event to process it again:

```sql
update inbox_event
set status = 'PENDING', attempts = 0, next_attempt_at = now()
where id = 123 and status = 'FAILED';
```

Or skip it, which continues with the later events and never processes this one:

```sql
update inbox_event
set status = 'PROCESSED'
where id = 123 and status = 'FAILED';
```
