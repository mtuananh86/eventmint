package io.eventmint.core.event

import io.eventmint.core.context.ContextId
import io.eventmint.core.types.ids.EventId
import kotlinx.datetime.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class EventRecordPositionTest {
    @Test
    fun `Long positions compare in ascending order`() {
        assertTrue(1L < 2L)
        assertEquals(0, 2L.compareTo(2L))
        assertTrue(3L > 2L)
    }

    @Test
    fun `EventRecord stores a Long position`() {
        val record =
            EventRecord(
                id = EventId("e-1"),
                type = "demo",
                contextId = ContextId("ctx"),
                occurredAt = Instant.parse("2026-01-01T00:00:00Z"),
                position = 42L,
                payload = """{"n":1}""",
                metadata = """{"n":2}""",
            )
        assertEquals(42L, record.position)
    }
}
