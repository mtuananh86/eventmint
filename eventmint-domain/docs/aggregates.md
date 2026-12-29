# Aggregates

- `AggregateRoot` — consistency boundary
- `AggregateEvent` — domain event
- `AggregateId` — stream identity
- `AggregateType` — stream type name
- `BaseAggregateScope` / `StateAggregateScope` — mutation helpers for non-ES and ES apps

Optimistic concurrency failures use `AggregateOutOfDate`. Missing aggregates use `AggregateNotFound`. Duplicate creates use `AggregateAlreadyExists`.
