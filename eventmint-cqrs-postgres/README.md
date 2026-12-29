# eventmint-cqrs-postgres

Postgres adapter for EventMint projectors.

- `PostgresProjectionDriver` wires the event log, checkpoints, and `LISTEN`/`NOTIFY`.
- Positions and notify payloads are `Long`.
- `listenNotifier(topic, pollTimeout)` decodes notify payloads as decimal positions.
- Checkpoints use `(projectorId, contextId, shard)`. Default shard is `1`.
- `creator()` and `appender()` expose the shared event-log writers.

Apply every `PostgresEventLogSchema.MIGRATION_SCRIPTS` file before use.
