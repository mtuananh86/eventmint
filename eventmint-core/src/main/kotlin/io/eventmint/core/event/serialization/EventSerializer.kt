package io.eventmint.core.event.serialization

import io.eventmint.core.event.Event

/**
 * JSON serializer for domain event payloads.
 *
 * The default implementation uses kotlinx.serialization. Applications can supply another JSON library.
 */
interface EventSerializer {
    fun serialize(event: Event): String

    fun <E : Event> deserialize(payload: String, eventClass: Class<E>): E
}
