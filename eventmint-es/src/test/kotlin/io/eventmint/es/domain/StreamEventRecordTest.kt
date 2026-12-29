package io.eventmint.es.domain

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EventRecord
import io.eventmint.core.types.ids.EventId
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.domain.aggregateId
import io.eventmint.es.domain.matchesType
import kotlinx.datetime.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class StreamEventRecordTest {
    private object CounterType : AggregateType {
        override fun name(): String = "counter"
    }

    @Test
    fun `stream event record stores a Long position`() {
        val record =
            StreamEventRecord(
                id = EventId("event-1"),
                type = "created",
                contextId = ContextId("ctx"),
                occurredAt = Instant.fromEpochMilliseconds(1),
                position = 5L,
                payload = """{"n":1}""",
                metadata = """{"n":2}""",
                streamId = AggregateId("agg-1"),
                streamType = CounterType,
            )

        assertEquals(5, record.position)
        assertEquals(AggregateId("agg-1"), record.streamId)
    }

    @Test
    fun `record constructor copies persisted event fields`() {
        val eventRecord =
            EventRecord(
                id = EventId("event-2"),
                type = "updated",
                contextId = ContextId("ctx"),
                occurredAt = Instant.fromEpochMilliseconds(2),
                position = 6,
                payload = """{"n":3}""",
                metadata = """{"n":4}""",
            )

        val streamRecord =
            StreamEventRecord(
                eventRecord,
                streamId = AggregateId("agg-2"),
                streamType = CounterType,
            )

        assertEquals(eventRecord.id, streamRecord.id)
        assertEquals(eventRecord.type, streamRecord.type)
        assertEquals(eventRecord.contextId, streamRecord.contextId)
        assertEquals(eventRecord.occurredAt, streamRecord.occurredAt)
        assertEquals(eventRecord.position, streamRecord.position)
        assertEquals(AggregateId("agg-2"), streamRecord.streamId)
        assertEquals(CounterType, streamRecord.streamType)
        assertEquals(eventRecord, streamRecord.toEventRecord())
        assertEquals(AggregateId("agg-2"), streamRecord.aggregateId())
        assertTrue(streamRecord.matchesType(CounterType))
        assertFalse(
            streamRecord.matchesType(
                object : AggregateType {
                    override fun name(): String = "other"
                },
            ),
        )
    }
}
