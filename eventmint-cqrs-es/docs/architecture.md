# eventmint-cqrs-es architecture

| Package | Role |
|---|---|
| `io.eventmint.cqes.handler` | `AggregateHandler`, options, execution result |
| `io.eventmint.cqes.aggregate` | `AggregateScope`, buffered scope, `appendMetadata` |

The public mutation surface is one buffered `MutableAggregateScope` inside `create` / `update`.
