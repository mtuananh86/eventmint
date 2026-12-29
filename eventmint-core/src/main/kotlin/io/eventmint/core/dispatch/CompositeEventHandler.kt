package io.eventmint.core.dispatch

import io.eventmint.core.event.DispatchedEvent
import io.eventmint.core.event.EventTypeResolver

/**
 * Invokes child [handlers] whose [EventHandler.handledEventTypes] contains the routed type key
 * ([EventTypeResolver.typeOf] on [DispatchedEvent.event]). Child order is **argument order**.
 */
class CompositeEventHandler(
    private vararg val handlers: EventHandler,
) : EventHandler {
    override val handledEventTypes: Set<String> =
        handlers.flatMap { it.handledEventTypes }.toSet()

    override fun handle(delivery: DispatchedEvent) {
        val typeKey = EventTypeResolver.typeOf(delivery.event)
        for (handler in handlers) {
            if (typeKey in handler.handledEventTypes) {
                handler.handle(delivery)
            }
        }
    }
}
