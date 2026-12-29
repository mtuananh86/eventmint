# Projection specification

## Source

`CheckpointedEventSource` reads a durable log by `Long` position:

- `firstCursor` / `lastCursor`
- `replay(definition, from, to)`
- `sync(definition, cursor)`

`EventStream.receive()` returns the next `List<ProjectedEvent>` or null.

## Engine

`ProjectionEngine` runs one source:

- `replay` resumes from the checkpoint and catches up to the tail
- `rebuild` rewinds and re-reads history
- `liveSync` follows the tail

`replay` and `rebuild` are bounded catch-up. The caller starts `liveSync` separately.

## Checkpoint

`EventLogCheckpointState` stores `Long` positions:

- `lastProcessedPosition` — resume after this position
- `maxProcessedPosition` — positions at or under this value are replay

## Notifier

`CheckpointNotifier` delivers wake hints as `Long` positions. The engine re-reads the source after each hint. The payload is not an event batch.
