package io.eventmint.core.event

import io.eventmint.core.context.ContextId
import kotlinx.datetime.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ProjectedEventTest {
    private object DemoEvent : Event {
        override val occurredAt: Instant = Instant.fromEpochMilliseconds(1)
    }

    @Test
    fun `projected event defaults to empty metadata`() {
        val delivery =
            ProjectedEvent(
                event = DemoEvent,
                contextId = ContextId("orders"),
                position = 4L,
                replay = false,
            )
        assertEquals(EmptyEventMetadata, delivery.metadata)
        assertFalse(delivery.replay)
        assertEquals(4L, delivery.position)
    }

    @Test
    fun `projected event keeps replay and metadata`() {
        val metadata = MapEventMetadata(mapOf("k" to "v"))
        val delivery =
            ProjectedEvent(
                event = DemoEvent,
                contextId = ContextId("orders"),
                position = 9L,
                replay = true,
                metadata = metadata,
            )
        assertTrue(delivery.replay)
        assertEquals(metadata, delivery.metadata)
    }

    @Test
    fun `dispatched event defaults to empty metadata`() {
        val dispatched = DispatchedEvent(DemoEvent)
        assertEquals(EmptyEventMetadata, dispatched.metadata)
        assertEquals(DemoEvent, dispatched.event)
    }
}
