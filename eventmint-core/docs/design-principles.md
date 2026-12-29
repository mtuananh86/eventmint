# Design principles

- Keep domain `Event` thin: payload and `occurredAt`.
- Persist event and audit payload/metadata as JSON only. Default serde is kotlinx JSON.
- Put tracing, actor, and request fields on `EventMetadata`.
- Use `Config` for construction and setup. Use `MutableMetadata` for runtime contextual data.
- Dispatch lists. One event is a one-item list.
- Use `Long` for durable log positions.
- Keep `PublishOptions` and `ConsumeOptions` as runtime markers. Adapters define concrete option types.
- Construct buses explicitly. Core does not discover providers.
