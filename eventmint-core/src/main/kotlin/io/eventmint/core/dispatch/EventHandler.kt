package io.eventmint.core.dispatch

import io.eventmint.core.event.DispatchedEvent

/**
 * Synchronous consumer for [DispatchedEvent] deliveries. Routing uses [handledEventTypes] only;
 * subscribe APIs must not duplicate type lists ([InMemoryEventDispatcher] matches
 * `EventTypeResolver.typeOf(event)`).
 *
 * One [InMemoryEventDispatcher.dispatch] call invokes matching handlers sequentially on the
 * caller's thread. Concurrent [InMemoryEventDispatcher.dispatch] calls from different threads
 * may invoke the same handler at the same time, so handler implementations that can be
 * dispatched concurrently must be thread-safe. Ordering is guaranteed within one dispatch
 * call, not across concurrent calls. The dispatcher does not provide durable delivery.
 */
interface EventHandler {
    val handledEventTypes: Set<String>

    fun handle(delivery: DispatchedEvent)
}
