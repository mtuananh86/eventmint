# Aggregate handler

```kotlin
val handler = buildAggregateHandler(
    store,
    definition,
    auditWrite = { audit, aggregateId, createdBy ->
        audits.write(audit.toPostgresNewAudit(streamId = aggregateId.value, createdBy = createdBy))
    },
)

handler.create(id) {
    emit(OrderCreated(...), context.appendMetadata())
}

handler.update(id) {
    emit(OrderShipped(...), context.appendMetadata())
    audit("ShipmentNotified", payloadJson)
}
```

- Update loads once at the start of the block.
- `root` folds each `emit` in memory.
- `audit` does not change `root` or `version`.
- Pass `auditStore` to write the core `EncodedAudit`. `AuditStore.write` stays stream-unaware.
- Pass `auditWrite` when the adapter needs extra write columns such as stream and creator.
- `AggregateHandlerOptions.retry` re-runs the whole block.
- `AggregateHandlerOptions.flushRetry` retries persistence only.
