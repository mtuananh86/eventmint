# Extensibility

- Implement `CheckpointedEventSource` for another durable log.
- Implement `ProjectorCheckpointStore` for another checkpoint database.
- Implement `CheckpointNotifier` for another wake channel. Hint payloads are `Long` positions.
- Supply `ProjectionDriver` to wire source, store, and notifier.

Positions stay `Long`. EventMint event logs do not use another cursor type.
