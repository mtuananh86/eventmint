package io.eventmint.core.event.type

import io.eventmint.core.event.Event

/**
 * Resolves event type using fully qualified class name.
 */
class FullyQualifiedClassNameResolver : ClassToTypeResolver {
    override fun tryResolve(eventClass: Class<out Event>): String = eventClass.name
}
