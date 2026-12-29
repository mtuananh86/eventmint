# Design principles

- Keep aggregate roots persistence-agnostic.
- Keep domain events as `AggregateEvent` implementations of core `Event`.
- Encode events through `AggregateEventCodec`, including `EventMetadata`.
