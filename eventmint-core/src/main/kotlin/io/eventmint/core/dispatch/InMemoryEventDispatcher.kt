package io.eventmint.core.dispatch

import io.eventmint.core.event.DispatchedEvent
import io.eventmint.core.event.EventTypeResolver
import java.io.Closeable
import java.util.concurrent.CopyOnWriteArrayList

/**
 * Synchronous in-memory [EventDispatcher] with [EventSubscriber] support.
 *
 * **Semantics**
 * - Routing: `EventTypeResolver.typeOf(delivery.event)` must be in [EventHandler.handledEventTypes].
 * - Registration order defines handler order among those that match a type.
 * - [dispatch] walks [events] in list order, then handlers in registration order.
 *   Fail-fast: the first exception propagates and aborts the rest of the list.
 * - **Threading:** [subscribe] and [dispatch] use a copy-on-write snapshot of handlers; a [dispatch]
 *   in progress does not see subscribers added or removed during that call. Handlers run on the
 *   caller's thread. No internal parallelism within one [dispatch] call; concurrent [dispatch]
 *   calls from different threads may interleave handler invocations and may invoke the same
 *   handler at once. Handler implementations used under concurrent dispatch must be thread-safe.
 *   This dispatcher does not serialize all delivery and does not provide durable delivery.
 */
class InMemoryEventDispatcher :
    EventDispatcher,
    EventSubscriber {
    private val handlers = CopyOnWriteArrayList<EventHandler>()

    override fun subscribe(handler: EventHandler): Closeable {
        handlers.add(handler)
        return Closeable { handlers.remove(handler) }
    }

    override fun dispatch(events: List<DispatchedEvent>) {
        if (events.isEmpty()) return
        val snapshot = handlers.toList()
        for (delivery in events) {
            val typeKey = EventTypeResolver.typeOf(delivery.event)
            for (handler in snapshot) {
                if (typeKey in handler.handledEventTypes) {
                    handler.handle(delivery)
                }
            }
        }
    }
}

/**
 * Returns a new [InMemoryEventDispatcher] for local in-process event routing.
 *
 * **"Live"** means **local** (same process, same runtime, no message broker).
 * For cross-boundary messaging use [io.eventmint.core.bus.EventBus].
 *
 * The returned instance implements both [EventDispatcher] and [EventSubscriber] so callers can
 * subscribe handlers and dispatch deliveries from the same object.
 */
fun buildLiveDispatcher(): InMemoryEventDispatcher = InMemoryEventDispatcher()
