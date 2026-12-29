# eventmint-es-postgres

Postgres `EventStore`.

- `PostgresEventStore` reads and writes the shared `streams` / `events` tables.
- Version 1 folds current state from `loadEventsPage`. Positions are `Long`. `loadEvents` still materializes the full stream.
- `PostgresCreatedByResolver` supplies nullable `events.created_by`. Use `none()` when the writer does not record a creator.
- Audit rows use `PostgresAuditStore` from `eventmint-eventlog-postgres`.

`payload` and `metadata` are JSON text stored as `jsonb`, the same default as kapi.

```kotlin
val store = PostgresEventStore(
    dataSource = dataSource,
    createdBy = PostgresCreatedByResolver.constant(serviceId),
    topology = EventLogTopology.PerContext,
)
val audits = PostgresAuditStore(dataSource)
// write(encoded) for the core fact; write(encoded.toPostgresNewAudit(streamId, createdBy)) to attach stream and creator; page with PostgresAuditQuery
```
