package io.eventmint.es.aggregate.repository

import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.domain.StreamEventRecord
import kotlinx.datetime.Instant

/**
 * Outcome of appending to an aggregate via [AggregateAppender].
 *
 * Built entirely from the write — no aggregate reload is needed.
 *
 * @property appendedEvents [StreamEventRecord]s for appended [io.eventmint.core.event.Event] payloads.
 */
data class AggregateAppendResult(
    val id: AggregateId,
    val type: AggregateType,
    val newVersion: Long,
    val appendedEvents: List<StreamEventRecord>,
    val lastAppendedAt: Instant,
)
