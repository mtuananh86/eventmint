package io.eventmint.core.event.serialization

import io.eventmint.core.event.Event
import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.serializer

/**
 * Default [EventSerde] using kotlinx.serialization JSON.
 *
 * Event classes must be `@Serializable`. Supply another [EventSerde] to use a different JSON library.
 */
class JsonEventSerde(
    private val json: Json = EventJson,
) : EventSerde {
    override fun serialize(event: Event): String =
        json.encodeToString(eventSerde(event.javaClass), event)

    override fun <E : Event> deserialize(payload: String, eventClass: Class<E>): E =
        json.decodeFromString(eventSerde(eventClass), payload)
}

@Suppress("UNCHECKED_CAST")
internal fun <E : Any> eventSerde(eventClass: Class<E>): KSerializer<E> =
    serializer(eventClass) as KSerializer<E>
