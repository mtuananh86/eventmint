# Aggregates

`AggregateDefinition` holds context, type, codec, create/update folds, and optional `loadStrategy`.

`defaultLoadStrategy()` returns `AggregateLoadStrategy.Full` when the definition leaves the strategy null.

`Aggregate` is the loaded root plus version and stream metadata. It carries no events. History reads use `EventStore.loadEventsPage`, and newly written rows are on `AggregateAppendResult.appendedEvents`.
