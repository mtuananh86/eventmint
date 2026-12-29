# Commands and models

`CreateCommand` and `UpdateCommand` remain markers. Native CQRS may dispatch them through `CommandBus`. Aggregate writes still call `AggregateHandler` directly. The aggregate id is supplied by the caller:

```kotlin
fun handle(id: OrderId, command: ShipOrder, context: CommandContext) {
    handler.update(id) {
        emit(OrderShipped(...), context.appendMetadata())
    }
}
```

`CommandContext.metadata` is `MutableMetadata`. `CommandContext.appendMetadata()` builds `MapEventMetadata` for `emit`.
