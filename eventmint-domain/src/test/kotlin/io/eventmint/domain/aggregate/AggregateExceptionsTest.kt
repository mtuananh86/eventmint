package io.eventmint.domain.aggregate

import io.eventmint.domain.types.ids.AggregateId
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

class AggregateExceptionsTest {
    private val id = AggregateId("order-1")

    @Nested
    inner class Hierarchy {
        @Test
        fun `every standard error is an AggregateException for that id`() {
            val errors = listOf(
                AggregateAlreadyExists(id),
                AggregateNotFound(id),
                InvalidAggregateReplay(id, got = "Unknown", want = "OrderPlaced"),
                AggregateOutOfDate(id),
            )

            errors.forEach { error ->
                assertIs<AggregateException>(error)
                assertEquals(id, error.id)
            }
        }
    }

    @Nested
    inner class AlreadyExists {
        @Test
        fun `create conflict names the aggregate id`() {
            val error = AggregateAlreadyExists(id)

            assertEquals(id, error.id)
            assertTrue(error.message!!.contains("already exists"))
            assertTrue(error.message!!.contains("order-1"))
        }
    }

    @Nested
    inner class NotFound {
        @Test
        fun `missing aggregate names the aggregate id`() {
            val error = AggregateNotFound(id)

            assertEquals(id, error.id)
            assertTrue(error.message!!.contains("No such aggregate"))
            assertTrue(error.message!!.contains("order-1"))
        }
    }

    @Nested
    inner class InvalidReplay {
        @Test
        fun `replay failure keeps the observed and expected types`() {
            val error = InvalidAggregateReplay(id, got = "Unknown", want = "OrderPlaced")

            assertEquals(id, error.id)
            assertEquals("Unknown", error.got)
            assertEquals("OrderPlaced", error.want)
            assertTrue(error.message!!.contains("Unknown"))
            assertTrue(error.message!!.contains("OrderPlaced"))
        }
    }

    @Nested
    inner class OutOfDate {
        @Test
        fun `version mismatch without versions stays retryable and names the id`() {
            val error = AggregateOutOfDate(id)

            assertEquals(id, error.id)
            assertNull(error.expectedVersion)
            assertNull(error.actualVersion)
            assertTrue(error.message!!.contains("out-of-date"))
            assertTrue(error.message!!.contains("order-1"))
        }

        @Test
        fun `version mismatch records expected and actual versions`() {
            val error = AggregateOutOfDate(id, expectedVersion = 2, actualVersion = 4)

            assertEquals(2L, error.expectedVersion)
            assertEquals(4L, error.actualVersion)
            assertTrue(error.message!!.contains("version is 4, expected 2"))
        }
    }
}
