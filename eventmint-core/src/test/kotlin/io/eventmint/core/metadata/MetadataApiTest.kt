package io.eventmint.core.metadata

import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Runtime metadata store, typed keys, and map conversion used by command context.
 */
class MetadataApiTest {
    private val traceId = MetadataKey.ofString("traceId")
    private val attempt = MetadataKey.ofInt("attempt")
    private val sampled = MetadataKey.ofBoolean("sampled")
    private val tags = MetadataKey.ofMap("tags")
    private val missing = MetadataKey.ofString("missing")

    @Nested
    inner class ImmutableMetadata {
        @Test
        fun `builder merge and fallbacks round trip through toMap`() {
            val base = Metadata.build {
                traceId to "trace-1"
                attempt to 1
            }
            val overlay = Metadata.build {
                traceId to "trace-2"
                sampled to true
            }
            val merged = base.merge(overlay).with(attempt, 2)

            assertEquals("trace-2", merged[traceId])
            assertEquals(2, merged.require(attempt))
            assertEquals(true, merged[sampled])
            assertTrue(merged.has(sampled))
            assertFalse(merged.has(missing))
            assertEquals("fallback", merged.getOrDefault(missing, "fallback"))
            assertTrue(Metadata.EMPTY.isEmpty())
            assertEquals(0, Metadata.empty().size())
            assertEquals(merged, merged)
            assertTrue(merged.toString().startsWith("Metadata"))

            val raw = merged.toMap()
            assertEquals("trace-2", raw["traceId"])

            val rebuilt = Metadata.fromMap(raw)
            assertEquals("trace-2", rebuilt[traceId])
            assertEquals("trace-2", rebuilt.toMutable()[traceId])
        }

        @Test
        fun `require fails when the key is absent`() {
            assertFailsWith<IllegalStateException> { Metadata.empty().require(attempt) }
        }

        @Test
        fun `numeric map values coerce to the key type`() {
            val metadata = Metadata.fromMap(
                mapOf(
                    "attempt" to 2L,
                    "tags" to mapOf("env" to "prod"),
                ),
            )

            assertEquals(2, metadata[attempt])
            assertEquals("prod", metadata.require(tags)["env"])
        }

        @Test
        fun `invalid coercion fails fast`() {
            val custom = MetadataKey.of("kind", Kind::class)
            val stored = Metadata.fromMap(mapOf("kind" to "other"))
            assertFailsWith<ClassCastException> { stored[custom] }
        }
    }

    @Nested
    inner class MutableRuntimeMetadata {
        @Test
        fun `mutable metadata stores removes and snapshots values`() {
            val metadata = MutableMetadata.empty()
            metadata[traceId] = "abc-123"
            metadata.setRaw("attempt", 3)

            assertEquals("abc-123", metadata[traceId])
            assertEquals(3, metadata[attempt])
            assertTrue(metadata.has(traceId))
            assertEquals(2, metadata.size())

            metadata.merge(Metadata.build { sampled to true })
            assertEquals(true, metadata[sampled])
            metadata.remove(sampled)
            assertNull(metadata[sampled])
            assertFalse(metadata.isEmpty())

            val frozen = metadata.toMetadata()
            assertEquals("abc-123", frozen[traceId])
            assertEquals(metadata.toMap()["traceId"], "abc-123")
            assertEquals(metadata.toMap(), MutableMetadata.fromMap(metadata.toMap()).toMap())
            assertTrue(metadata.toString().startsWith("MutableMetadata"))
        }

        @Test
        fun `mutable require and getOrDefault follow the same rules as Metadata`() {
            val metadata = MutableMetadata.fromMap(mapOf("traceId" to "abc"))
            assertEquals("abc", metadata.require(traceId))
            assertEquals("fallback", metadata.getOrDefault(missing, "fallback"))
            assertFailsWith<IllegalStateException> { metadata.require(attempt) }
        }
    }

    @Nested
    inner class Keys {
        @Test
        fun `metadata keys compare by name and type and keep description copies`() {
            val fromFactory = MetadataKey.ofString("traceId", "current trace")
            val described = traceId.withDescription("current trace")
            assertEquals("current trace", fromFactory.description)
            assertEquals(fromFactory, described)
            assertEquals(traceId, described)
            assertEquals(traceId.hashCode(), described.hashCode())
            assertTrue(described.toString().contains("current trace"))
            assertEquals(MetadataKey.of("attempt", Int::class), attempt)
            assertEquals(
                "retry attempt",
                MetadataKey.of("attempt", Int::class, "retry attempt").description,
            )
            assertEquals("sampled flag", MetadataKey.ofBoolean("sampled", "sampled flag").description)
            assertEquals("request tags", MetadataKey.ofMap("tags", "request tags").description)
        }
    }

    private enum class Kind { A, B }
}
