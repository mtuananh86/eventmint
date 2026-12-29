package io.eventmint.core.event.type

import io.eventmint.core.event.Event

/**
 * Strategy for mapping event classes and persisted event type strings.
 */
interface EventTypeStrategy {
    fun typeOf(eventClass: Class<out Event>): String

    fun typeOf(event: Event): String = typeOf(event.javaClass)

    fun classFor(type: String): Class<out Event>
}
