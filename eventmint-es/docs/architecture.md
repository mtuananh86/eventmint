# eventmint-es architecture

`EventStore` in `io.eventmint.es.event.repository` owns stream rows and event rows. History reads use `loadEventsPage`. Current-state load folds those pages.

`AggregateStore` in `io.eventmint.es.aggregate.repository` composes loader, appender, and creator. Each successful domain write may dispatch in-process events.

`AuditStore` in `io.eventmint.core.audit` is separate. Audit rows do not enter load, fold, or domain projectors.

Persistence exceptions live in `io.eventmint.es.exception`: `AggregateDeliveryFailed`, `AmbiguousCommitException`, and `RetryablePersistenceException`.
