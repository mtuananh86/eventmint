package io.eventmint.core.event.serialization

import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.MapEventMetadata
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import kotlinx.serialization.Contextual
import kotlinx.serialization.Serializable
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@Serializable
private data class JsonWireEvent(
    @Contextual override val occurredAt: Instant = Clock.System.now(),
    val value: Int,
) : Event

@Serializable
private data class JsonWireMetadata(
    val traceId: String,
) : EventMetadata

class JsonDefaultsTest {
    @Test
    fun `default event serializer roundtrips JSON`() {
        val serializer = buildEventSerializer()
        val event = JsonWireEvent(value = 7)
        val payload = serializer.serialize(event)
        val decoded = serializer.deserialize(payload, JsonWireEvent::class.java)
        assertEquals(7, decoded.value)
        assertTrue(payload.contains("\"value\":7"))
    }

    @Test
    fun `default metadata codec encodes maps and typed metadata`() {
        val codec = buildEventMetadataCodec()
        assertEquals("{}", codec.encode(EmptyEventMetadata))

        val mapped = codec.decode(codec.encode(MapEventMetadata(mapOf("actor" to "u1")))) as MapEventMetadata
        assertEquals("u1", mapped.values["actor"])

        val typedCodec = buildEventMetadataCodec(metadataClass = JsonWireMetadata::class.java)
        val typed = typedCodec.decode(typedCodec.encode(JsonWireMetadata("t-1"))) as JsonWireMetadata
        assertEquals("t-1", typed.traceId)
    }

    @Test
    fun `custom event serializer can replace the default JSON library`() {
        val serializer =
            object : EventSerializer {
                override fun serialize(event: Event): String = """{"custom":true}"""

                override fun <E : Event> deserialize(payload: String, eventClass: Class<E>): E {
                    @Suppress("UNCHECKED_CAST")
                    return JsonWireEvent(value = 1) as E
                }
            }
        assertEquals("""{"custom":true}""", serializer.serialize(JsonWireEvent(value = 7)))
        assertEquals(1, serializer.deserialize("{}", JsonWireEvent::class.java).value)
    }
}
