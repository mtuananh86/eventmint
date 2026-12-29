package io.eventmint.es.domain

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EventRecord
import io.eventmint.core.event.PersistedEvent
import io.eventmint.core.types.ids.EventId
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import kotlinx.datetime.Instant

/**
 * Event-sourced aggregate record: persisted event fields plus stream identity.
 *
 * [payload] and [metadata] are JSON text. [position] is the durable ordering position for this row
 * (same role as [EventRecord.position] on [EventRecord]).
 * [streamId] / [streamType] identify the aggregate instance and type alongside [contextId].
 */
data class StreamEventRecord(
    override val id: EventId,
    override val type: String,
    override val contextId: ContextId,
    override val occurredAt: Instant,
    val position: Long,
    override val payload: String,
    override val metadata: String,
    val streamId: AggregateId,
    val streamType: AggregateType,
) : PersistedEvent {
    constructor(
        record: EventRecord,
        streamId: AggregateId,
        streamType: AggregateType,
    ) : this(
        id = record.id,
        type = record.type,
        contextId = record.contextId,
        occurredAt = record.occurredAt,
        position = record.position,
        payload = record.payload,
        metadata = record.metadata,
        streamId = streamId,
        streamType = streamType,
    )

    fun toEventRecord(): EventRecord =
        EventRecord(
            id = id,
            type = type,
            contextId = contextId,
            occurredAt = occurredAt,
            position = position,
            payload = payload,
            metadata = metadata,
        )
}

fun StreamEventRecord.aggregateId(): AggregateId = streamId

fun StreamEventRecord.matchesType(aggregateType: AggregateType): Boolean =
    streamType.name() == aggregateType.name()
