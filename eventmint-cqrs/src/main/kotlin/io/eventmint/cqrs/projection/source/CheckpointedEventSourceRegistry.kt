package io.eventmint.cqrs.projection.source

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EventLogTopology

/**
 * Resolves the log for a bounded context.
 *
 * [EventLogTopology.PerContext] returns that context's sequence.
 * [EventLogTopology.Global] returns the shared sequence for every context id.
 */
interface CheckpointedEventSourceRegistry {
    val topology: EventLogTopology

    fun resolve(contextId: ContextId): CheckpointedEventSource
}
