package io.eventmint.core.dispatch

import io.eventmint.core.event.DispatchedEvent

/**
 * In-process event dispatcher for application and domain event handling.
 *
 * [dispatch] accepts a list. One event is a one-item list. Handlers register by
 * [EventHandler.handledEventTypes]; dispatch routes deliveries to matching handlers
 * synchronously on the caller's thread.
 *
 * This is distinct from:
 * - **[io.eventmint.core.bus.EventBus]** — infrastructure-facing transport for external messaging systems.
 * - A CQRS projector — durable read-model consumer with replay and checkpointing.
 *
 * The default implementation is [InMemoryEventDispatcher]. Subscription lifecycle is managed
 * via [EventSubscriber.subscribe].
 */
interface EventDispatcher {
    fun dispatch(events: List<DispatchedEvent>)
}
