package io.eventmint.core.event.type

import io.eventmint.core.event.Event

/**
 * Forward-only resolver used by composite strategies.
 */
fun interface ClassToTypeResolver {
    fun tryResolve(eventClass: Class<out Event>): String?
}
