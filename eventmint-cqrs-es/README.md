# eventmint-cqrs-es

Buffered aggregate handler on CQRS and event sourcing.

```kotlin
handler.update(id) {
    emit(OrderShipped(...))
    audit("ShipmentNotified", payload)
}
```

`create` and `update` load once, fold in memory, and persist when the block returns. `createAsync` and `updateAsync` are the suspend forms.

Pass an `AuditStore` to `buildAggregateHandler` when the block calls `audit`. `AuditStore.write` stays stream-unaware. Pass `auditWrite` when the adapter needs extra write columns such as stream and creator.
