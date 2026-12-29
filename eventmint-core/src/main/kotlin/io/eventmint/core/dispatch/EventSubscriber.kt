package io.eventmint.core.dispatch

import java.io.Closeable

interface EventSubscriber {
    /**
     * Registers [handler] for its [EventHandler.handledEventTypes]. [Closeable.close] unsubscribes.
     *
     * Handler order for overlapping types follows **registration order** (see [InMemoryEventDispatcher]).
     */
    fun subscribe(handler: EventHandler): Closeable
}
