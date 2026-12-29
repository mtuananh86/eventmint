# Design principles

- One command block may emit many events. Version increases by event count.
- Load the aggregate once per update block.
- Persist when the block returns.
- Use `audit` for facts that do not change aggregate state.
- Keep block `retry` and `flushRetry` on `AggregateHandlerOptions`.
