package io.eventmint.domain.aggregate

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.MapEventMetadata
import io.eventmint.core.event.PersistedEvent
import io.eventmint.core.event.envelope.EventEnvelopeDecoder
import io.eventmint.core.event.envelope.EventEnvelopeEncoder
import io.eventmint.core.types.ids.EventId
import io.eventmint.domain.types.ids.AggregateId
import kotlinx.datetime.Instant
import org.junit.jupiter.api.Nested
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * Aggregate id helpers and the typed envelope codec used by event-sourced stores.
 */
class AggregateEventCodecTest {
    private val contextId = ContextId("orders")
    private val occurredAt = Instant.fromEpochMilliseconds(10)

    @Nested
    inner class AggregateIds {
        @Test
        fun `random and uuid constructors produce a non-blank aggregate id`() {
            val fromUuid = AggregateId(UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"))
            assertEquals("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", fromUuid.value)
            assertTrue(AggregateId.randomId().value.isNotBlank())
        }
    }

    @Nested
    inner class Codec {
        @Test
        fun `encode and decode round trip the expected event type`() {
            val codec = buildAggregateEventCodec(encoder(), decoder(), Created::class.java)
            val encoded = codec.encode(Created("n1", occurredAt), contextId, MapEventMetadata(mapOf("src" to "test")))
            val decoded = codec.decode(record(encoded))
            assertEquals("n1", decoded.name)
            assertEquals(occurredAt, decoded.occurredAt)
        }

        @Test
        fun `decode rejects a payload whose runtime type is not the expected class`() {
            val codec = buildAggregateEventCodec(encoder(), decoder(returnsOther = true), Created::class.java)
            val encoded = encoder().encode(Created("n1", occurredAt), contextId)
            val error = assertFailsWith<IllegalArgumentException> { codec.decode(record(encoded)) }
            assertTrue(error.message!!.contains("Decoded event type mismatch"))
        }

        @Test
        fun `encode uses the default empty metadata map`() {
            val codec = buildAggregateEventCodec(encoder(), decoder(), Created::class.java)
            val encoded = codec.encode(Created("n1", occurredAt), contextId)
            assertEquals("Created", encoded.type)
        }
    }

    private data class Created(
        val name: String,
        override val occurredAt: Instant,
    ) : AggregateEvent

    private data class Other(
        override val occurredAt: Instant,
    ) : Event

    private fun encoder() = object : EventEnvelopeEncoder {
        override fun encode(
            event: Event,
            contextId: ContextId,
            metadata: EventMetadata,
        ): EncodedEvent =
            EncodedEvent(
                contextId = contextId,
                id = EventId("e-1"),
                type = event::class.simpleName!!,
                occurredAt = event.occurredAt,
                payload = """{"name":"${(event as Created).name}"}""",
                metadata = "{}",
            )
    }

    private fun decoder(returnsOther: Boolean = false) = object : EventEnvelopeDecoder {
        override fun decode(record: PersistedEvent): Event =
            if (returnsOther) {
                Other(record.occurredAt)
            } else {
                Created(record.payload.substringAfter("\"name\":\"").substringBefore("\""), record.occurredAt)
            }
    }

    private fun record(encoded: EncodedEvent) = object : PersistedEvent {
        override val id = encoded.id
        override val type = encoded.type
        override val contextId = encoded.contextId
        override val occurredAt = encoded.occurredAt
        override val payload = encoded.payload
        override val metadata = encoded.metadata
    }
}
