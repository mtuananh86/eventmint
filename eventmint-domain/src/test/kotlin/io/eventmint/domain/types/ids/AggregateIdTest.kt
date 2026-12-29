package io.eventmint.domain.types.ids

import io.eventmint.core.types.ids.Identifier
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertSame

class AggregateIdTest {
    private data class ExternalId(
        override val value: String,
    ) : Identifier

    @Nested
    inner class ToAggregateId {
        /** Identity: AggregateId passes through unchanged. */
        @Test
        fun `toAggregateId returns same instance when already aggregateId`() {
            val id = AggregateId("agg-1")

            val out = id.toAggregateId()

            assertSame(id, out)
        }

        /** Non-AggregateId Identifier values wrap into AggregateId. */
        @Test
        fun `toAggregateId wraps other identifier types`() {
            val id = ExternalId("ext-42")

            val out = id.toAggregateId()

            assertEquals("ext-42", out.value)
        }
    }
}
