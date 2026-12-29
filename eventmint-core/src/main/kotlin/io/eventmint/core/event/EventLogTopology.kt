package io.eventmint.core.event

/**
 * How an event log assigns positions.
 *
 * [PerContext] — each bounded context has its own position sequence.
 * [Global] — one position sequence shared by every context.
 *
 * This is a storage choice. Writers and readers of the same log must use the same topology.
 */
enum class EventLogTopology {
    PerContext,
    Global,
}
