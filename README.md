# event-reliability

Reliable event delivery between a database and Kafka, as two Spring Boot apps.

| Module | Content |
| --- | --- |
| [`outbox`](outbox/README.md) | App on port 8080 that publishes the events of a Postgres table to Kafka |
| [`inbox`](inbox/README.md) | App on port 8081 that stores those events in its own database and processes them |
| `common` | Library with the retry backoff calculation and the header names; no Spring |

`outbox` and `inbox` depend on `common` and not on each other.

## How events flow

1. A writer inserts a row into `outbox_event` in the same transaction as its
   business change.
2. The outbox publishes the row to the Kafka topic `outbox-events`.
3. The inbox consumes the record and stores it in `inbox_event`. A repeated
   `event-id` is ignored. A record that cannot be stored goes to
   `outbox-events.DLT`.
4. The inbox passes each stored event to an `InboxEventHandler`.

Delivery from the outbox is at least once. The inbox processes each event
successfully once, in order per aggregate. See the two module READMEs for the
limits of these guarantees.

## Build

Requires Java 25. The tests start Postgres and Kafka with Testcontainers, so
Docker must be running for the build.

```sh
./gradlew clean build
```

## Run

Each app has its own database. Create the databases and the topics first, as the
module READMEs describe, then start each app in its own terminal:

```sh
DB_USER=postgres DB_PASSWORD=secret ./gradlew :outbox:bootRun
```

```sh
DB_USER=postgres DB_PASSWORD=secret ./gradlew :inbox:bootRun
```

Both apps read `DB_URL`, with different defaults. Do not set one `DB_URL` for
both.
