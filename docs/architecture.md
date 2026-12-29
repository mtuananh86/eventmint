# Architecture

EventMint is split so an application can take only the layers it needs.

```
eventmint-core
    ├── eventmint-domain
    ├── eventmint-cqrs
    ├── eventmint-eventlog-postgres
    │       ├── eventmint-cqrs-postgres
    │       └── eventmint-es-postgres
    └── eventmint-es
            └── eventmint-cqrs-es
```

| Module | Responsibility |
|---|---|
| `eventmint-core` | `Event`, `EventMetadata`, audit types, `AuditStore`, `DispatchedEvent`, in-process dispatch, `EventBus`, config, retry |
| `eventmint-domain` | DDD markers and aggregate exceptions |
| `eventmint-cqrs` | `CommandBus`, `Command` / `CommandContext`, projectors, checkpoints, `Long` positions |
| `eventmint-eventlog-postgres` | `streams`, `events`, `audits`, `PostgresAuditStore`, commit-ordered positions |
| `eventmint-cqrs-postgres` | Checkpoint store, event-log source, `LISTEN`/`NOTIFY` |
| `eventmint-es` | `EventStore`, loader/appender/creator |
| `eventmint-es-postgres` | Postgres event store |
| `eventmint-cqrs-es` | `AggregateHandler` with one buffered create/update block |

## Event shapes

- Domain `Event` is the in-memory payload plus `occurredAt`.
- Persisted event and audit payload/metadata are JSON text. Default serde is kotlinx JSON.
- `EventMetadata` sits beside the event. Applications define one metadata class and cast when they read it.
- `CommandContext.metadata` is runtime `MutableMetadata`. `Config` stays on construction and setup types.
- `DispatchedEvent` is the in-process delivery.
- `ProjectedEvent` adds `contextId`, `position`, and `replay`.

## Writes

- `emit` writes domain events. Each event increases `streams.version` by 1.
- `audit` writes `audits`. Audit rows have no position and do not change version.
- `created_by` is a nullable `uuid` on both `events` and `audits`.

## Reads

Projectors page by `Long` position, save a two-field checkpoint, and label already-seen positions as replay.
