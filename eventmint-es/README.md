# eventmint-es

Event store and aggregate persistence.

- `EventStore` in `io.eventmint.es.event.repository` loads and appends streams
- `AggregateLoader`, `AggregateAppender`, `AggregateCreator` in `io.eventmint.es.aggregate.repository`
- `AggregateLoadStrategy.Full` folds complete history from `loadEventsPage`
- `AuditStore` in `io.eventmint.core.audit` stores audit-only facts

Successful writes can dispatch `DispatchedEvent` lists. A handler failure after commit throws `AggregateDeliveryFailed` from `io.eventmint.es.exception`.
