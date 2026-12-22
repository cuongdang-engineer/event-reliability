# outbox

Polls a Postgres outbox table and publishes its events to one Kafka topic. The
service creates the table with a Flyway migration. Several instances can poll the
same table at once.

## Run

See the [root README](../README.md) for the requirements and the build. To run the service, create the database and the topic first, then:

```sh
DB_USER=postgres DB_PASSWORD=secret ./gradlew :outbox:bootRun
```

Run it from the repository root. The service listens on port 8080, and the build
puts its jar under `outbox/build/libs/`.

The topic must already exist, unless the broker creates topics itself. The service
never creates it.

## Configuration

Environment variables:

| Variable | Default |
| --- | --- |
| `DB_URL` | `jdbc:postgresql://localhost:5432/event_reliability` |
| `DB_USER` | empty |
| `DB_PASSWORD` | empty |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |

Properties in `outbox/src/main/resources/application.yaml`, with the prefix `event-reliability.outbox`. An
invalid value stops the service at startup.

| Property | Default | Meaning | Allowed values |
| --- | --- | --- | --- |
| `topic` | `outbox-events` | Topic that receives every event | not blank |
| `poll-interval` | `1s` | Wait after a poll that found nothing | positive |
| `batch-size` | `50` | Most events claimed by one poll | at least 1 |
| `max-attempts` | `10` | Failed attempts before an event becomes `FAILED` | at least 1 |
| `initial-backoff` | `5s` | Wait after the first failure; doubles after each further one | positive |
| `max-backoff` | `10m` | Longest wait between attempts | at least `initial-backoff` |

## The outbox table

`outbox_event` is created by
`outbox/src/main/resources/db/migration/V1__create_outbox_event.sql`.

| Column | Meaning |
| --- | --- |
| `id` | Generated; defines the publishing order |
| `event_id` | Generated UUID that identifies the event to consumers |
| `aggregate_id` | The entity the event belongs to; must be unique across entity types |
| `event_type` | Type of the event |
| `payload` | Event body, as `jsonb` |
| `status` | `PENDING`, `PUBLISHED` or `FAILED` |
| `attempts` | Number of failed attempts |
| `next_attempt_at` | Earliest time of the next attempt |
| `last_error` | Cause of the last failure |
| `created_at` | When the row was inserted |
| `published_at` | When the event was published |

A writer supplies three columns. Run the insert in the same transaction as the
business change, so that both are committed or neither is:

```sql
begin;

update orders set status = 'PLACED' where id = 42;

insert into outbox_event (aggregate_id, event_type, payload)
values ('order-42', 'OrderPlaced', '{"orderId": 42, "total": 99.5}');

commit;
```

Published rows are kept; the service never deletes them.

## The Kafka record

| Part | Content |
| --- | --- |
| Key | `aggregate_id` |
| Value | `payload` as a JSON string |
| Header `event-id` | `event_id`, as UTF-8 text |
| Header `event-type` | `event_type`, as UTF-8 text |

Postgres may change the whitespace and key order of the payload.

Delivery is at least once. A crash between sending an event and marking its row
sends the event again, so consumers must ignore an `event-id` they have already
handled.

## Ordering

Events with the same `aggregate_id` are published one at a time, in `id` order.
Different aggregates do not wait for each other.

Postgres assigns `id` at insert, not at commit. If two concurrent transactions
insert events for the same aggregate, the higher `id` can be committed and
published first. Writers must not insert events for the same aggregate in
concurrent transactions, for example by locking the entity's row first.

## Failures

A failed event is retried with a growing delay. After `max-attempts` failures it
becomes `FAILED`, with the cause in `last_error`. A `FAILED` event blocks the later
events of its aggregate, and no others, until someone resolves it.

A Kafka outage uses up attempts too. With the defaults, an event becomes `FAILED`
after about 30 minutes of continuous failure. That is the sum of the delays; time
spent waiting for sends to time out comes on top.

Find the failed events:

```sql
select id, event_id, aggregate_id, event_type, attempts, last_error
from outbox_event
where status = 'FAILED'
order by id;
```

After fixing the cause, reset an event to publish it again:

```sql
update outbox_event
set status = 'PENDING', attempts = 0, next_attempt_at = now()
where id = 123 and status = 'FAILED';
```

Or skip it, which continues with the later events and never sends this one:

```sql
update outbox_event
set status = 'PUBLISHED'
where id = 123 and status = 'FAILED';
```
