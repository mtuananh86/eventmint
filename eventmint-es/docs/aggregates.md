# Aggregates

`AggregateDefinition` holds context, type, codec, create/update folds, and optional `loadStrategy`.

`defaultLoadStrategy()` returns `AggregateLoadStrategy.Full` when the definition leaves the strategy null.

`Aggregate` is the loaded root plus version. Load leaves `eventRecords` empty. After emit, scopes attach the newly appended rows. History reads use `EventStore.loadEventsPage`.
