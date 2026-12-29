package io.eventmint.es.event.repository

import io.eventmint.es.domain.StreamEventRecord

/**
 * Result of [EventStore.append] or [EventStore.createStream]: persisted event rows plus the new
 * [io.eventmint.es.domain.StreamRecord.version] after the write (optimistic lock advanced on the aggregate metadata row).
 */
data class EventAppendResult(
    val appendedEvents: List<StreamEventRecord>,
    val newAggregateVersion: Long,
)
