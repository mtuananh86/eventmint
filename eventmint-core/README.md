# eventmint-core

Foundational types for EventMint: events, event metadata, audits, runtime metadata, in-process dispatch, a broker-neutral event bus, config, and retry.

Persisted event and audit payload/metadata are JSON text. The default codec is kotlinx JSON.

## Packages

- `io.eventmint.core.event` — `Event`, `EventMetadata`, `EventMetadataCodec`, `DispatchedEvent`, `ProjectedEvent`, `EventRecord`
- `io.eventmint.core.page` — `Page<T, C>`, `pageFromLookahead`
- `io.eventmint.core.audit` — `Audit`, `EncodedAudit`, `AuditRecord`, `AuditCursor`, paged `AuditStore<C, Q>`
- `io.eventmint.core.dispatch` — `EventDispatcher`, `EventHandler`, `InMemoryEventDispatcher`, `buildEventHandler`
- `io.eventmint.core.bus` — `EventBus`, `PublishOptions`, `ConsumeOptions`
- `io.eventmint.core.config` — `Config` for construction and setup
- `io.eventmint.core.metadata` — `Metadata`, `MutableMetadata`, `MetadataKey` for runtime contextual data. `MetadataKey` factories accept an optional description
- `io.eventmint.core.retry` — retry specs and executors
- `io.eventmint.core.auth` — `AuthContext`

See [docs](docs/README.md).
