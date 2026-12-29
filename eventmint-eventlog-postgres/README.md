# eventmint-eventlog-postgres

Shared Postgres event log for EventMint adapters.

This module owns the schema and the write path. It depends on `eventmint-core` only, so a CQRS-only app, an ES-only app, and a CQRS+ES app can share one log without pulling the other adapter.

- `PostgresEventLogSchema` loads `V1__eventmint_create_event_log.sql` and the Liquibase changelog. V1 creates `streams`, `events`, and `audits`. Event and audit `payload` and `metadata` are `jsonb`.
- `PostgresAuditStore` writes and pages audit-only rows. Audit writes do not allocate a position and do not change stream version. Pages use `audit_id`. Core `AuditStore.write` accepts `EncodedAudit` and leaves stream and creator null. Attach those columns with `EncodedAudit.toPostgresNewAudit` and `write(PostgresNewAudit)`. Stream page filters live on `PostgresAuditQuery`. `created_by` is nullable on `events` and `audits`.
- `PostgresStreamCreator` starts a new stream. It inserts a `streams` row at version = event count and throws `PostgresStreamAlreadyExists` if the id is taken.
- `PostgresEventAppender` adds events to an existing stream. It advances `streams.version` with a guarded update (`where version = expected`, or no check when the expected version is null) and never inserts a stream, so a missing stream throws `PostgresStreamNotFound` and a stream at another version throws `PostgresStreamConflict`.
- Both writers then take `pg_advisory_xact_lock` for the log, ask a `PostgresPositionAllocator` for the batch of positions, insert the `events` rows in order with one JDBC batch (including `created_by`), and send at most one `pg_notify` after the last event. The advisory lock stays in place so positions commit in order. Every error is thrown before the log lock. `create(stream)` and `append(append)` open and commit their own transaction. `create(connection, stream)` and `append(connection, append)` join the caller's open transaction (auto-commit must be off) and neither commits nor rolls back. Keep that transaction short: the log lock is held until it ends. See [Writing events](#writing-events).
- `PostgresSequenceAllocator` (default) reads `events_position_seq` with `nextval`. `PostgresCounterTableAllocator` increments one `event_log_counters` row per log and leaves no gaps. Both allocate a whole append in one statement. Implement `PostgresPositionAllocator.next` for any other source; `nextBatch` then falls back to one `next` per event.
- `EventLogTopology` and `NotificationTopic` live in `eventmint-core`. Writers and readers of one log must use the same topology.

`projector_checkpoints` is created by the same schema script so CQRS projectors can share the database. This module does not read or write that table. One live runner owns each `(projector_id, context_id, shard)`. The default shard is `1`. The supported Postgres deploy today is one live instance per projector and context.

Adapters:

- CQRS projectors: [`eventmint-cqrs-postgres`](../eventmint-cqrs-postgres/README.md)
- ES `EventStore`: [`eventmint-es-postgres`](../eventmint-es-postgres/README.md)

## Writing events

Pick the method by whether the stream exists yet, then pick the form by what else you write.

| | Events are the only write (default) | Other rows must commit with the events |
|---|---|---|
| New stream | `creator.create(stream)` | `creator.create(connection, stream)` |
| Existing stream | `appender.append(append)` | `appender.append(connection, append)` |

Use the same topology and allocator as every other writer and reader of this log:

```kotlin
val creator = PostgresStreamCreator(dataSource, EventLogTopology.PerContext)
val appender = PostgresEventAppender(dataSource, EventLogTopology.PerContext)
```

A CQRS-only app can also obtain both writers from `PostgresProjectionDriver.creator()` / `appender()`, which lock with the driver's `logTopology`.

### New stream

```kotlin
creator.create(
    PostgresNewStream(
        contextId = orderContext, streamId = orderId, streamType = "Order",
        events = listOf(PostgresNewEvent(newId(), "OrderPlaced", now, payload, createdBy = customerId)),
        notifyTopic = NotificationTopic("order_events"),
    ),
) // the stream starts at version = number of events
```

### Existing stream

```kotlin
val (state, version) = load(orderId)       // read state and its version
val events = decide(command, state)         // business rules, outside any transaction

try {
    appender.append(
        PostgresEventAppend(
            contextId = orderContext, streamId = orderId, streamType = "Order",
            expectedStreamVersion = version, events = events,
            notifyTopic = NotificationTopic("order_events"),
        ),
    )
} catch (e: PostgresStreamConflict) {
    // another writer appended first: reload, decide again, retry (bounded)
}
```

Pass the loaded version as `expectedStreamVersion`. Null skips the check, only for streams with no consistency rule; readers still see the events in order. `append` never creates a stream.

### Writing other rows in the same transaction

```kotlin
dataSource.connection.use { connection ->
    connection.autoCommit = false                    // required; an auto-commit connection is rejected
    try {
        outbox.insert(connection, message)           // other writes first, before the log lock
        appender.append(connection, append)          // or creator.create(connection, stream)
        connection.commit()                          // straight away; the notify is delivered now
    } catch (error: Throwable) {
        connection.rollback()                        // on any error; never commit after a failure
        throw error
    }
}
```

Caller transaction rules:

1. Load and decide before opening the transaction. No remote calls or slow work inside it.
2. Turn auto-commit off. In auto-commit mode every statement commits on its own: the log lock would be released after one statement, and the version update and each event would commit separately. The appender rejects such a connection before any SQL runs.
3. Run other writes before `create` or `append`. The log lock is taken inside them and held until commit, so work after them makes every other writer to the log wait.
4. Commit straight after `create` or `append`.
5. Roll back on any exception, including non-SQL ones. A SQL failure already makes Postgres refuse the commit, but a non-SQL failure after the version update would commit the new version without its events.
6. If your other writes lock rows that other code also locks, take them in the same order everywhere, before the append, so writers cannot deadlock.

A conflict rolls back your other writes too: reload, decide again, and retry the whole block.

### Errors

| Error | Meaning | Action |
|---|---|---|
| `PostgresStreamConflict` | another writer appended first | reload, decide again, retry |
| `PostgresStreamNotFound` | no stream with this id | fix the id or `create` first; do not retry |
| `PostgresStreamAlreadyExists` | the id is taken | duplicate command or wrong id; do not retry |
| `IllegalArgumentException` | no events, or auto-commit left on | fix the call |
| `SQLException` | failure before commit; the owned write was rolled back | retry that persist |
| `PostgresAmbiguousCommit` | owned commit acknowledgement was lost and event ids could not prove presence or absence | do not retry; resolve those event ids on the writer database |

`create(stream)` and `append(append)` resolve a lost commit acknowledgement by the event ids of that write. All ids present returns the original result. No ids present rethrows the commit failure. The connection-joining forms leave commit uncertainty to the caller.

### Why the appender locks the log

A sequence hands out numbers when `nextval` runs, not when the transaction commits. Without a lock, position 11 can commit before position 10. A projector paging `position > 10` after seeing 11 never reads 10. The advisory lock is held until commit, so appends to one log commit in position order.

Rollbacks can leave gaps with the sequence allocator. Readers accept gaps; only late-committing positions are unsafe.

### Choosing the log topology

| Log written as | Lock | PerContext readers | Global readers |
|---|---|---|---|
| `EventLogTopology.Global` | One lock for every append | Safe | Safe |
| `EventLogTopology.PerContext` (default) | One lock per context; contexts append in parallel | Safe | Unsafe: a global reader can pass a position that commits later |

A per-context lock orders commits only inside one context, so a global reader could pass a position from context B before an earlier position from context A commits. With `PostgresCounterTableAllocator`, per-context positions also repeat across contexts. Pick `Global` when any projector reads across contexts; pick `PerContext` when every projector reads one context and you want parallel appends.

`PostgresProjectionDriver` rejects global readers on a per-context log. `PostgresEventStore` writes with the topology you pass it; use the same value as the projectors.

Notify hints only wake the engine. It always reads its own source up to that source's tail, so a shared channel across contexts is safe for both topologies.

Apply the EventMint schema before use. The SQL scripts live on the classpath under `db/eventmint/migration/` and follow the Flyway versioned name `V<version>__<description>.sql`. Run those scripts before any application migration. `PostgresEventLogSchema.MIGRATION_SCRIPTS` lists the file names in order. `PostgresEventLogSchema.DDL` is the same SQL concatenated, for a direct apply. Liquibase can include `db/eventmint/changelog/db.changelog-eventmint.xml` as the first include in the application master changelog. See [Schema migrations](#schema-migrations) and [`docs/postgres-migrations.md`](../docs/postgres-migrations.md).

The log is two tables: `streams.stream_id` is the aggregate id and the primary key, and `version` is the optimistic lock. `context_id` is a required `uuid` and `type` is a required column on that row. `events` is append-only, stores `context_id` on each row, and `position` is the log cursor. The payload format is configured in code and is not a column.

The `events` primary key is `event_id`. Global topology needs `position` unique across `events`. Per-context topology keeps positions unique on `(context_id, position)`. The script also creates `events_position_seq` and `event_log_counters` for the built-in allocators, and the non-unique `events_position_idx` for global reads.

## Schema migrations

EventMint ships the event-log schema as versioned SQL files so Flyway, Liquibase, or a plain JDBC apply can create it. The scripts are the source of truth. `PostgresEventLogSchema` loads them from the JAR.

`V1__eventmint_create_event_log.sql` creates `streams`, `events`, indexes, `events_position_seq`, `event_log_counters`, and `projector_checkpoints`. The checkpoint key is `(projector_id, context_id, shard)`, and the default shard is `'1'`. Apply that script before application migrations.

Flyway, Liquibase, several libraries, and the `migrateAll` helper are in [`docs/postgres-migrations.md`](../docs/postgres-migrations.md).

## Tests

`PostgresWriteConcurrencyTest` needs Docker. `PostgresTestDatabase` starts one `postgres:17.2-alpine` container through Testcontainers for the whole run, applies every `PostgresEventLogSchema.MIGRATION_SCRIPTS` file, and shares one HikariCP pool. Every other test runs on fakes.

All tests in this module use the business contexts in `TestContext`: `Order`, `Product`, `Customer`, `Business`, `Payment`, and `Inventory`. Each has a fixed `uuid` id, a stream type, a typical event type, a notify channel, and a created_by id stored on its events. Because the ids are fixed, `PostgresWriteConcurrencyTest` truncates `streams`, `events`, `audits`, and `event_log_counters` before each test. With [container reuse](https://java.testcontainers.org/features/reuse/) on (`testcontainers.reuse.enable=true` in `~/.testcontainers.properties`), the container is kept running between runs. This module uses database `eventmint_eventlog_testing` so parallel tests in `eventmint-es-postgres` do not share tables. Set `CI_DB_JDBC_URL` to use an existing server instead; the fixture still switches to that module database name.

Each test class groups its tests into scenarios with JUnit `@Nested` inner classes, so reports show one heading per scenario. Add a new case to the scenario it belongs to, or add a new nested class for a new kind of scenario.

| Test class | Scenarios |
|---|---|
| `PostgresEventAppenderTest` | `AppendTransaction`, `VersionCheck`, `CallerTransaction`, `RequestValidation`, `ColumnTypes`, `LogLock`, `Notify`, `PositionAllocators`, `Schema` |
| `PostgresStreamCreatorTest` | `CreateTransaction`, `CallerTransaction`, `RequestValidation`, `ColumnTypes` |
| `PostgresWriteConcurrencyTest` | `StreamCreation`, `OptimisticConcurrency`, `CommitOrder`, `PositionAllocation`, `FailureAndRollback` |
| `PostgresEventLogSchemaTest` | `MigrationScripts` |

| Test class | Covers |
|---|---|
| `PostgresEventAppenderTest` | append SQL, statement order, bound types including `created_by`, error mapping, caller transactions, and notify, on a recording JDBC fake |
| `PostgresStreamCreatorTest` | create SQL, already-exists, caller transactions, and `created_by` binds, on the same fake |
| `PostgresWriteConcurrencyTest` | real Postgres, concurrent writers: concurrent creates (one wins, the rest already exist); concurrent appends at one version (one wins, the rest conflict); reload-and-retry lands each append once; a reader paging `position > cursor` never skips a slow commit, per context and global; gapless counter positions; large batches; 100 concurrent writes in one context and across contexts; `created_by` stored on create and append; a writer that fails after its version update rolls back, so a writer waiting at the same version succeeds and the global log lock is released; a failed event insert rolls back the version, and a caller transaction cannot commit it |
| `PostgresAuditStoreTest` | audit inserts with and without `stream_id`, nullable `created_by`, UUID paging, and no stream version change |

Each guarantee was checked by breaking it on purpose: removing the log lock fails the two "never skips" tests, removing `AND version = ?` fails the concurrent-appends test, and committing instead of rolling back on error fails the two fail-after-update tests.

```shell
./gradlew :eventmint-eventlog-postgres:test --tests '*PostgresWriteConcurrencyTest'
```
