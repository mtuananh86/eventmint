# Projection

Implement `Projector.project(events: List<ProjectedEvent>)`.

`RunnableProjector` adds:

- `replay()` — resume from the checkpoint and catch up to the current tail
- `rebuild()` — rewind and re-read history
- `liveSync()` — follow the tail until stopped

`replay()` and `rebuild()` return after catch-up. Call `liveSync()` afterwards when the process should keep following the log:

```kotlin
projector.replay()
if (live) projector.liveSync()
```

Use `buildEventHandler` to route a batch to typed handlers. `handle` may take the event, the event plus replay flag, or the event plus `ProjectedEvent`.

`ProjectorDefinition.config` is a `Config`. Checkpoints use `(projectorId, contextId, shard)`.
