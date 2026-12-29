# eventmint-cqrs architecture

Command handling uses `CommandBus` with `CommandHandler` and optional `CommandInterceptor`s, or a direct handler call with `CommandContext`.
`CommandContext.metadata` is `MutableMetadata`. Correlation, causation, and actor stay first-class context fields.

Projection:

1. A `CheckpointedEventSource` pages `ProjectedEvent` lists by `Long` position.
2. `DefaultProjectionEngine` runs `replay()`, `rebuild()`, and `liveSync()`.
3. `Projector.project` receives each batch.
4. Checkpoints save `lastProcessedPosition` and `maxProcessedPosition`.
