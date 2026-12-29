# eventmint-core architecture

Core has no database and no aggregate store.

- Domain code depends on `Event` and optional `EventMetadata`.
- Persisted event and audit payloads and metadata are JSON text. The default codec is kotlinx JSON.
- Audit facts use `Audit` / `AuditStore` and do not enter the event log.
- Cursor reads use `Page<T, C>` from `io.eventmint.core.page`. Cursor families stay on the store.
- In-process handlers receive `DispatchedEvent`.
- Projectors in `eventmint-cqrs` receive `ProjectedEvent`.
- Broker adapters implement `EventPublisher` and `EventConsumer`. Applications construct `DefaultEventBus` explicitly.
- `Config` holds construction and setup values. `MutableMetadata` holds runtime contextual data.
