package io.eventmint.core.event.serialization

import io.eventmint.core.event.Event

/**
 * JSON serde that serializes and deserializes domain event payloads.
 *
 * The default implementation uses kotlinx.serialization. Applications can supply another JSON library.
 */
interface EventSerde {
    fun serialize(event: Event): String

    fun <E : Event> deserialize(payload: String, eventClass: Class<E>): E
}
