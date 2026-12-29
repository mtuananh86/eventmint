package io.eventmint.core.dispatch

import io.eventmint.core.event.DispatchedEvent
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventType
import io.eventmint.core.event.EventTypeResolver
import kotlin.PublishedApi
import kotlin.reflect.KClass

/**
 * Build a typed [EventHandler] that routes [DispatchedEvent] deliveries to registered handler
 * methods, keyed by domain event class.
 *
 * Register with **`handle(::yourMethod)`**; the event type [E] is inferred from the method
 * reference signature. Every event class [E] must carry a [@EventType][EventType] annotation —
 * the type string is resolved once at construction so failures are immediate rather than deferred
 * to the first delivery.
 *
 * ## Handler shapes
 *
 * - **`(E) -> Unit`** — domain event only.
 * - **`(E, DispatchedEvent) -> Unit`** — domain event and the full delivery, including metadata.
 */
fun buildEventHandler(
    block: EventHandlerScope.() -> Unit,
): EventHandler = EventHandlerScope().apply(block).build()

/**
 * Registration scope for [buildEventHandler].
 *
 * Each [handle] call registers one typed handler for one event class. Attempting to register
 * the same event class twice throws [IllegalStateException] immediately.
 */
class EventHandlerScope internal constructor() {
    private val handlers = mutableMapOf<KClass<out Event>, (DispatchedEvent) -> Unit>()

    private fun <E : Event> registerSlot(
        eventClass: KClass<E>,
        slot: (DispatchedEvent) -> Unit,
    ) {
        val typeString = EventTypeResolver.typeOf(eventClass.java)
        check(!handlers.containsKey(eventClass)) {
            "Duplicate handler registered for eventType='$typeString' (${eventClass.simpleName})"
        }
        handlers[eventClass] = slot
    }

    @PublishedApi
    internal fun <E : Event> registerEventOnly(
        eventClass: KClass<E>,
        invoke: (E) -> Unit,
    ) {
        registerSlot(eventClass) { delivery ->
            @Suppress("UNCHECKED_CAST")
            invoke(delivery.event as E)
        }
    }

    @PublishedApi
    internal fun <E : Event> registerWithDelivery(
        eventClass: KClass<E>,
        invoke: (E, DispatchedEvent) -> Unit,
    ) {
        registerSlot(eventClass) { delivery ->
            @Suppress("UNCHECKED_CAST")
            invoke(delivery.event as E, delivery)
        }
    }

    /** Register a handler that receives the domain event only. */
    inline fun <reified E : Event> handle(noinline handler: (E) -> Unit) {
        registerEventOnly(E::class, handler)
    }

    /** Register a handler that receives the domain event and the full delivery. */
    inline fun <reified E : Event> handle(noinline handler: (E, DispatchedEvent) -> Unit) {
        registerWithDelivery(E::class, handler)
    }

    @PublishedApi
    internal fun build(): EventHandler {
        val snapshot = handlers.toMap()
        val handledTypes: Set<String> =
            snapshot.keys
                .map { EventTypeResolver.typeOf(it.java) }
                .toSet()

        return object : EventHandler {
            override val handledEventTypes: Set<String> = handledTypes

            override fun handle(delivery: DispatchedEvent) {
                snapshot[delivery.event::class]?.invoke(delivery)
            }
        }
    }
}
