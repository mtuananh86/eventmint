package io.eventmint.es.aggregate

import io.eventmint.es.event.repository.EventStore

/**
 * How many physical event rows are loaded when hydrating an [Aggregate].
 *
 * Version 1 supports a full history load only. Snapshot loading can be added later
 * without changing this enum's role as the load-strategy hook.
 */
enum class AggregateLoadStrategy {
    /**
     * Fold every stream row via [EventStore.loadEventsPage]. [Aggregate.eventRecords] stays
     * empty after load. History reads use [EventStore.loadEventsPage].
     */
    Full,
}
