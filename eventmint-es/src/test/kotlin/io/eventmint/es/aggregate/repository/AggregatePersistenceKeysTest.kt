package io.eventmint.es.aggregate.repository

import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals

class AggregatePersistenceKeysTest {
    private object Orders : AggregateType {
        override fun name(): String = "orders"
    }

    @Nested
    inner class StreamKeys {
        /** Stream id string equals aggregate id value. */
        @Test
        fun `aggregateStreamId uses underlying aggregate id value`() {
            assertEquals("order-1", aggregateStreamId(AggregateId("order-1")))
        }

        /** Stream type string equals aggregate type name. */
        @Test
        fun `aggregateStreamType uses aggregate type name`() {
            assertEquals("orders", aggregateStreamType(Orders))
        }
    }
}
