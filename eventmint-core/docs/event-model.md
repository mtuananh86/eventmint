# Event model

## Event

```kotlin
interface Event {
    val occurredAt: Instant
}
```

## Metadata

`EventMetadata` is a non-generic marker for the persisted envelope beside a domain event. An application defines one metadata class for every context and casts when it reads a delivery.

Runtime invocation attributes such as command tracing live on `MutableMetadata`, not on `Config` and not on `EventMetadata`. Higher modules copy that runtime bag into `MapEventMetadata` when events are written.

`EmptyEventMetadata` is the empty value. `MapEventMetadata` stores named values. `EventMetadataCodec` encodes metadata to the JSON text stored on persisted rows.

EventMint persists event and audit `payload` and `metadata` as JSON text. The default serializer is kotlinx.serialization JSON (`EventJson`, aligned with kapi `eventJson`). Supply another `EventSerializer` or `EventMetadataCodec` to use a different JSON library. `@Serializable` event and metadata classes should mark `Instant` fields `@Contextual`, or register `InstantIso8601Serializer` themselves.

## Deliveries

- `DispatchedEvent(event, metadata)` — in-process dispatch
- `ProjectedEvent(event, contextId, position, replay, metadata)` — projector delivery

## Persistence

- `EncodedEvent` — write model with JSON `payload` and `metadata`
- `PersistedEvent` — stored JSON payload and metadata
- `EventRecord` — persisted event plus commit-ordered `position: Long`
