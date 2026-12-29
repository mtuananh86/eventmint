package io.eventmint.core.bus

import java.time.Instant
import java.util.UUID

/**
 * Generic transport-facing event message used when publishing or consuming on an external bus.
 *
 * @property id Stable message id for tracing, deduplication, and auditing.
 * @property type Logical event type name (for example `"business.created"`).
 * @property destination Logical broker destination.
 * @property key Optional routing or ordering hint.
 * @property payload Application payload.
 * @property headers Logical event or application headers (not transport metadata).
 * @property timestamp Creation or publication time.
 */
data class EventMessage<T : Any>(
    val id: String = UUID.randomUUID().toString(),
    val type: String,
    val destination: String,
    val key: String? = null,
    val payload: T,
    val headers: Map<String, String> = emptyMap(),
    val timestamp: Instant = Instant.now(),
)
