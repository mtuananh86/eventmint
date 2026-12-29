package io.eventmint.core.event

import io.eventmint.core.context.ContextId

/**
 * Projection delivery of one domain [event] from a durable log.
 *
 * [position] is the commit-ordered log position. [replay] is true when an earlier run already
 * covered [position]. Handlers that must be idempotent use [replay] and [position].
 */
data class ProjectedEvent(
    val event: Event,
    val contextId: ContextId,
    val position: Long,
    val replay: Boolean,
    val metadata: EventMetadata = EmptyEventMetadata,
)
