package io.eventmint.es.domain

import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import kotlinx.datetime.Instant

/**
 * Aggregate metadata row (typically the **streams** table in storage): one row per aggregate instance.
 *
 * @property id Aggregate identity / persistence key for this aggregate's event log.
 * @property type Logical aggregate type (routing, deserialization).
 * @property version Optimistic concurrency token for this row.
 *  [io.eventmint.es.event.repository.EventStore.append] must CAS **only** this value (not fields on [EventRecord]).
 *  After a successful write, [version] becomes [io.eventmint.es.event.repository.EventAppendResult.newAggregateVersion].
 *  Version increases by the number of domain events in the write.
 * @property createdAt Time the metadata row was created.
 * @property updatedAt Time the metadata row was last updated.
 */
data class StreamRecord(
    val id: AggregateId,
    val type: AggregateType,
    val version: Long,
    val createdAt: Instant,
    val updatedAt: Instant,
)
