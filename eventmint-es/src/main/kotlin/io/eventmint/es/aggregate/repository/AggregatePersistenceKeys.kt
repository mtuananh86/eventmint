package io.eventmint.es.aggregate.repository

import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId

/**
 * String keys used by [EventStore] implementations to associate persisted events with an aggregate instance
 * (separate from [io.eventmint.core.event.EventRecord], which does not carry aggregate identity).
 */
fun aggregateStreamId(aggregateId: AggregateId): String = aggregateId.value

fun aggregateStreamType(aggregateType: AggregateType): String = aggregateType.name()
