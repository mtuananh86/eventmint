package io.eventmint.core.event.test

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventRecord
import io.eventmint.core.event.EventType
import io.eventmint.core.event.MapEventMetadata
import io.eventmint.core.event.envelope.buildEventEnvelopeDecoder
import io.eventmint.core.event.envelope.buildEventEnvelopeEncoder
import io.eventmint.core.event.id.RandomEventIdGenerator
import io.eventmint.core.event.serialization.buildEventMetadataCodec
import io.eventmint.core.event.serialization.buildEventSerializer
import io.eventmint.core.event.type.AnnotationClassToTypeResolver
import io.eventmint.core.event.type.CompositeEventTypeStrategy
import io.eventmint.core.event.type.EventTypeCatalog
import io.eventmint.core.event.type.ExplicitOverrideResolver
import io.eventmint.core.event.type.SimpleClassNameResolver
import io.eventmint.core.event.type.compositeEventTypeStrategy
import io.eventmint.core.types.ids.EventId
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import kotlinx.serialization.Contextual
import kotlinx.serialization.Serializable
import org.junit.jupiter.api.Nested
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

@Serializable
@EventType("envelope.test.annotated")
private data class AnnotatedWireEvent(
    @Contextual override val occurredAt: Instant = Clock.System.now(),
    val value: Int,
) : Event

private data class PlainWireEvent(
    override val occurredAt: Instant = Clock.System.now(),
    val name: String,
) : Event

/**
 * Integration tests for the core event wire pipeline: [CompositeEventTypeStrategy] and catalog merging,
 * and [buildEventEnvelopeEncoder] / [buildEventEnvelopeDecoder] JSON round-trips.
 */
class EventTypeStrategyEnvelopeIntegrationTest {
    @Nested
    inner class CompositeStrategyResolution {
        /** Resolver chain maps classes to wire types and supports reverse lookup. */
        @Test
        fun `composite strategy applies resolver order and reverse lookup`() {
            val strategy = CompositeEventTypeStrategy(
                knownEventClasses = setOf(AnnotatedWireEvent::class.java, PlainWireEvent::class.java),
                resolvers = listOf(
                    ExplicitOverrideResolver(mapOf(PlainWireEvent::class.java to "plain.override")),
                    AnnotationClassToTypeResolver(),
                    SimpleClassNameResolver(),
                ),
            )

            assertEquals("envelope.test.annotated", strategy.typeOf(AnnotatedWireEvent::class.java))
            assertEquals("plain.override", strategy.typeOf(PlainWireEvent::class.java))
            assertEquals(PlainWireEvent::class.java, strategy.classFor("plain.override"))
        }
    }

    @Nested
    inner class DuplicateResolverRejection {
        /** Duplicate logical types from explicit overrides are rejected at construction. */
        @Test
        fun `composite strategy rejects duplicate resolved types`() {
            assertFailsWith<IllegalArgumentException> {
                CompositeEventTypeStrategy(
                    knownEventClasses = setOf(AnnotatedWireEvent::class.java, PlainWireEvent::class.java),
                    resolvers = listOf(
                        ExplicitOverrideResolver(
                            mapOf(
                                AnnotatedWireEvent::class.java to "dup",
                                PlainWireEvent::class.java to "dup"
                            ),
                        ),
                    ),
                )
            }
        }
    }

    @Nested
    inner class CatalogMerging {
        /** compositeEventTypeStrategy merges multiple catalogs into one strategy. */
        @Test
        fun `catalog bootstrap helper merges catalogs for strategy`() {
            val strategy = compositeEventTypeStrategy(
                catalogs = listOf(
                    EventTypeCatalog { setOf(AnnotatedWireEvent::class.java) },
                    EventTypeCatalog { setOf(PlainWireEvent::class.java) },
                ),
                resolvers = listOf(
                    AnnotationClassToTypeResolver(),
                    SimpleClassNameResolver(),
                ),
            )
            assertEquals("envelope.test.annotated", strategy.typeOf(AnnotatedWireEvent::class.java))
            assertEquals("PlainWireEvent", strategy.typeOf(PlainWireEvent::class.java))
        }
    }

    @Nested
    inner class EnvelopeRoundtrip {
        /** Default encoder/decoder round-trips JSON payload and metadata through EventRecord. */
        @Test
        fun `default envelope encoder and decoder roundtrip event`() {
            val strategy = CompositeEventTypeStrategy(
                knownEventClasses = setOf(AnnotatedWireEvent::class.java),
                resolvers = listOf(AnnotationClassToTypeResolver(), SimpleClassNameResolver()),
            )
            val encoder = buildEventEnvelopeEncoder(
                eventTypeStrategy = strategy,
                eventSerializer = buildEventSerializer(),
                metadataCodec = buildEventMetadataCodec(),
                eventIdGenerator = RandomEventIdGenerator(),
            )
            val decoder = buildEventEnvelopeDecoder(
                eventTypeStrategy = strategy,
                eventSerializer = buildEventSerializer(),
            )

            val event = AnnotatedWireEvent(value = 42)
            val encoded = encoder.encode(
                event = event,
                contextId = ContextId("envelope-test-ctx"),
                metadata = MapEventMetadata(
                    mapOf(
                        "traceId" to UUID.randomUUID().toString(),
                        "tags" to setOf("a", "b"),
                    ),
                ),
            )
            assertEquals("envelope.test.annotated", encoded.type)
            assertEquals("envelope-test-ctx", encoded.contextId.value)
            assertTrue(encoded.payload.contains("\"value\":42"))
            assertTrue(encoded.metadata.contains("traceId"))

            val persisted = EventRecord(
                position = 1L,
                id = encoded.id,
                type = encoded.type,
                contextId = encoded.contextId,
                occurredAt = encoded.occurredAt,
                payload = encoded.payload,
                metadata = encoded.metadata,
            )

            val decoded = decoder.decode(persisted) as AnnotatedWireEvent
            assertEquals(42, decoded.value)
        }
    }

    @Nested
    inner class DecoderUnknownType {
        /** Decoder rejects persisted records whose type is not registered on the strategy. */
        @Test
        fun `decoder fails when persisted type is unknown to strategy`() {
            val strategy = CompositeEventTypeStrategy(
                knownEventClasses = setOf(AnnotatedWireEvent::class.java),
                resolvers = listOf(AnnotationClassToTypeResolver(), SimpleClassNameResolver()),
            )
            val decoder = buildEventEnvelopeDecoder(
                eventTypeStrategy = strategy,
                eventSerializer = buildEventSerializer(),
            )

            val unknownRecord = EventRecord(
                position = 10L,
                id = EventId.randomId(),
                type = "unknown.type",
                contextId = ContextId("envelope-test-ctx"),
                occurredAt = Clock.System.now(),
                payload = "{}",
                metadata = "{}",
            )
            assertFailsWith<IllegalStateException> {
                decoder.decode(unknownRecord)
            }
        }
    }
}
