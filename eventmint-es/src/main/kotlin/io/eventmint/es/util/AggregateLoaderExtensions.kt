package io.eventmint.es.util

import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateNotFound
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.*
import io.eventmint.es.aggregate.repository.AggregateLoader

/**
 * Loads an [Aggregate] from persisted events.
 *
 * Returns `null` when the aggregate does not exist (i.e. [AggregateNotFound]).
 */
fun <AR : AggregateRoot, E : AggregateEvent> AggregateLoader.loadOrNull(
    def: AggregateDefinition<AR, E>,
    id: AggregateId,
    loadStrategy: AggregateLoadStrategy = AggregateLoadStrategy.Full,
): Aggregate<AR, E>? =
    try {
        load(def, id, loadStrategy)
    } catch (_: AggregateNotFound) {
        null
    }
