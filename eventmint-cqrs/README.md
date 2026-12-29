# eventmint-cqrs

Command bus, command markers, and projection runtime.

- `Command`, `CreateCommand`, `UpdateCommand`, `CommandContext`
- `CommandBus`, `CommandHandler`, `CommandInterceptor`, `buildCommandBus`
- `CommandContext.metadata` is `MutableMetadata` for runtime request data. Setup values stay on `Config`.
- `Projector`, `RunnableProjector`, `BindingProjector`, `CompositeProjector`
- `DefaultProjectionEngine` with `replay()`, `rebuild()`, and `liveSync()`. Catch-up returns; call `liveSync()` to follow the log.
- Checkpoints keyed by `(projectorId, contextId, shard)`. Default shard is `1`.

Aggregate writes stay on `AggregateHandler` in `eventmint-cqrs-es`. This module does not provide an aggregate command bus.
