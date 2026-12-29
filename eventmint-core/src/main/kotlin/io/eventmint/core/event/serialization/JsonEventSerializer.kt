package io.eventmint.core.event.serialization

import io.eventmint.core.event.Event
import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.serializer

/**
 * Default [EventSerializer] using kotlinx.serialization JSON.
 *
 * Event classes must be `@Serializable`. Supply another [EventSerializer] to use a different JSON library.
 */
class JsonEventSerializer(
    private val json: Json = EventJson,
) : EventSerializer {
    override fun serialize(event: Event): String =
        json.encodeToString(eventSerializer(event.javaClass), event)

    override fun <E : Event> deserialize(payload: String, eventClass: Class<E>): E =
        json.decodeFromString(eventSerializer(eventClass), payload)
}

@Suppress("UNCHECKED_CAST")
internal fun <E : Any> eventSerializer(eventClass: Class<E>): KSerializer<E> =
    serializer(eventClass) as KSerializer<E>
