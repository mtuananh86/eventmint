# Event dispatcher

`EventDispatcher.dispatch` accepts `List<DispatchedEvent>`.

Handlers register by event type. `InMemoryEventDispatcher` routes matching handlers on the caller's thread. Dispatch is not durable.

```kotlin
val dispatcher = InMemoryEventDispatcher()
dispatcher.subscribe(buildEventHandler {
    handle<OrderPlaced> { delivery ->
        // delivery.event, delivery.metadata
    }
})
dispatcher.dispatch(listOf(DispatchedEvent(OrderPlaced(...))))
```
