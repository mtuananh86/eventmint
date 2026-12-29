package io.eventmint.core.event.type

import io.eventmint.core.event.Event

/**
 * Optional explicit override layer.
 */
class ExplicitOverrideResolver(
    private val overrides: Map<Class<out Event>, String>,
) : ClassToTypeResolver {
    override fun tryResolve(eventClass: Class<out Event>): String? = overrides[eventClass]
}
