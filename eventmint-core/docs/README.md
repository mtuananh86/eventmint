# eventmint-core docs

| Doc | Contents |
|---|---|
| [Architecture](architecture.md) | Packages and boundaries |
| [Design principles](design-principles.md) | What core owns |
| [Event model](event-model.md) | `Event`, event metadata, runtime metadata, records, deliveries |
| [Event record](event-record.md) | `Long` positions |
| [Page](page.md) | `Page<T, C>`, `pageFromLookahead`, exclusive `after` cursors |
| [Audit](audit.md) | `Audit`, `EncodedAudit`, `AuditRecord`, `AuditCursor`, paged `AuditStore<C, Q>` |
| [Event dispatcher](event-dispatcher.md) | In-process dispatch |
| [Event bus](event-bus.md) | Broker publish and consume |
| [Retry](retry.md) | Retry specs |
