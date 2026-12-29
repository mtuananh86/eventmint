package io.eventmint.core.event.type

import io.eventmint.core.event.Event
import io.eventmint.core.event.EventType

/**
 * Resolves event type from [EventType] annotation when present.
 */
class AnnotationClassToTypeResolver : ClassToTypeResolver {
    override fun tryResolve(eventClass: Class<out Event>): String? =
        eventClass.getAnnotation(EventType::class.java)?.value
}
