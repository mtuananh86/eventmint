# Aggregate repository

Types live in `io.eventmint.es.aggregate.repository`. Audit contracts live in `io.eventmint.core.audit`.

- `AggregateLoader.load` hydrates by folding `EventStore.loadEventsPage` and leaves `Aggregate.eventRecords` empty after load
- `AggregateCreator.create` starts a stream
- `AggregateAppender.append` adds events with expected version
- `buildAggregateStore` wires the three with an optional `EventDispatcher`

`AuditStore.write` stores one `EncodedAudit`. Stream identity is not a core write parameter. Adapter write rows may carry stream identity. Audit writes do not change stream version.
