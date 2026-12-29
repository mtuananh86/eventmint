# Design principles

- Keep command types as markers plus `CommandContext`.
- Route native CQRS commands through `CommandBus`, with optional interceptors.
- Keep `CommandContext.metadata` as `MutableMetadata`. Use `Config` for construction and setup.
- Use `Config` on `ProjectorDefinition` for startup adapter settings.
- Run projectors with explicit `replay()`, `rebuild()`, and `liveSync()`. Catch-up returns; the caller starts live sync separately.
- Keep Binding and Composite projectors, and `ProjectionRole`.
- Default projector shard is `1`.
