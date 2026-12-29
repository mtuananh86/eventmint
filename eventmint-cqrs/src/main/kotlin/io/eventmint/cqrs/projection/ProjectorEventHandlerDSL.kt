package io.eventmint.cqrs.projection

import io.eventmint.core.event.Event
import io.eventmint.core.event.EventType
import io.eventmint.core.event.EventTypeResolver
import io.eventmint.core.event.ProjectedEvent
import kotlin.PublishedApi
import kotlin.reflect.KClass

/**
 * Typed dispatcher for [Projector] implementations that receive [ProjectedEvent] lists.
 *
 * Created by [buildEventHandler]; store as a private field in the projector,
 * forward [handledEventTypes] to [EventSelector.Types] in [ProjectorDefinition],
 * and call [dispatch] inside [Projector.project].
 *
 * Deliveries whose event type has no registered handler are silently skipped.
 */
interface ProjectorEventDispatcher {
    val handledEventTypes: Set<String>

    fun dispatch(events: List<ProjectedEvent>)
}

/**
 * Build a [ProjectorEventDispatcher] that routes [ProjectedEvent] values to typed
 * handler methods, keyed by domain event class.
 *
 * ## Handler shapes
 *
 * - **`(E) -> Unit`** — domain event only.
 * - **`(E, Boolean) -> Unit`** — domain event and replay flag (`true` = catch-up, `false` = live).
 * - **`(E, ProjectedEvent) -> Unit`** — domain event and the full delivery.
 */
fun buildEventHandler(
    block: ProjectorHandlerScope.() -> Unit,
): ProjectorEventDispatcher = ProjectorHandlerScope().apply(block).build()

class ProjectorHandlerScope internal constructor() {
    private val handlers = mutableMapOf<KClass<out Event>, (ProjectedEvent) -> Unit>()

    private fun <E : Event> registerSlot(
        eventClass: KClass<E>,
        slot: (ProjectedEvent) -> Unit,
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
    internal fun <E : Event> registerEventAndReplay(
        eventClass: KClass<E>,
        invoke: (E, Boolean) -> Unit,
    ) {
        registerSlot(eventClass) { delivery ->
            @Suppress("UNCHECKED_CAST")
            invoke(delivery.event as E, delivery.replay)
        }
    }

    @PublishedApi
    internal fun <E : Event> registerWithDelivery(
        eventClass: KClass<E>,
        invoke: (E, ProjectedEvent) -> Unit,
    ) {
        registerSlot(eventClass) { delivery ->
            @Suppress("UNCHECKED_CAST")
            invoke(delivery.event as E, delivery)
        }
    }

    inline fun <reified E : Event> handle(noinline handler: (E) -> Unit) {
        registerEventOnly(E::class, handler)
    }

    @JvmName("handleWithReplay")
    inline fun <reified E : Event> handle(noinline handler: (E, Boolean) -> Unit) {
        registerEventAndReplay(E::class, handler)
    }

    @JvmName("handleWithDelivery")
    inline fun <reified E : Event> handle(noinline handler: (E, ProjectedEvent) -> Unit) {
        registerWithDelivery(E::class, handler)
    }

    @PublishedApi
    internal fun build(): ProjectorEventDispatcher {
        val snapshot = handlers.toMap()
        val handledTypes: Set<String> =
            snapshot.keys
                .map { EventTypeResolver.typeOf(it.java) }
                .toSet()

        return object : ProjectorEventDispatcher {
            override val handledEventTypes: Set<String> = handledTypes

            override fun dispatch(events: List<ProjectedEvent>) {
                for (delivery in events) {
                    snapshot[delivery.event::class]?.invoke(delivery)
                }
            }
        }
    }
}
