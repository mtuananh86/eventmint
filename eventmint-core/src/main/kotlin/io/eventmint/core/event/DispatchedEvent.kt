package io.eventmint.core.event

/**
 * In-process delivery of one domain [event] plus its [metadata].
 *
 * Dispatchers pass a list of these records. A single event is a one-item list.
 */
data class DispatchedEvent(
    val event: Event,
    val metadata: EventMetadata = EmptyEventMetadata,
)
