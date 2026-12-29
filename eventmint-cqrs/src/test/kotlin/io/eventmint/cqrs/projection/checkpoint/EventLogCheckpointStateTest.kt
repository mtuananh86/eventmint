package io.eventmint.cqrs.projection.checkpoint

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class EventLogCheckpointStateTest {
    @Test
    fun `factory starts at the start cursor with the watermark at the tail`() {
        val state = EventLogCheckpointState.factory().create(start = 0L, tail = 7L)

        assertEquals(EventLogCheckpointState(lastProcessedPosition = 0L, maxProcessedPosition = 7L), state)
        assertEquals(0L, state.resumeAfter)
    }

    @Test
    fun `replay covers cursors up to the watermark`() {
        val state = EventLogCheckpointState(lastProcessedPosition = 2L, maxProcessedPosition = 5L)

        assertTrue(state.isReplay(5L))
        assertFalse(state.isReplay(6L))
    }

    @Test
    fun `advance moves the resume cursor and only raises the watermark`() {
        val state = EventLogCheckpointState(lastProcessedPosition = 2L, maxProcessedPosition = 5L)

        assertEquals(EventLogCheckpointState(4L, 5L), state.advanceTo(4L))
        assertEquals(EventLogCheckpointState(9L, 9L), state.advanceTo(9L))
        assertEquals(EventLogCheckpointState(2L, 5L), state, "states are immutable")
    }

    @Test
    fun `rewind keeps the watermark so rebuilt cursors are labelled replay`() {
        val rewound = EventLogCheckpointState(lastProcessedPosition = 8L, maxProcessedPosition = 8L).rewindTo(0L)

        assertEquals(EventLogCheckpointState(0L, 8L), rewound)
    }

    @Test
    fun `merge keeps the furthest progress of each field`() {
        val merged = EventLogCheckpointState(3L, 10L).mergeWith(EventLogCheckpointState(6L, 7L))

        assertEquals(EventLogCheckpointState(6L, 10L), merged)
    }
}
