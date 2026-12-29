package io.eventmint.domain.types.ids

import io.eventmint.core.types.ids.Identifier
import java.util.UUID

/**
 * Aggregate instance identity.
 *
 * Persistence adapters may use [value] as a store key (for example the event-store stream id
 * in `eventmint-es`); the type itself is persistence-agnostic.
 */
data class AggregateId(
    override val value: String,
) : Identifier {
    constructor(uuid: UUID) : this(uuid.toString())

    companion object {
        /** Generates a new, globally unique aggregate id. */
        fun randomId() = AggregateId(UUID.randomUUID())
    }
}

/**
 * Maps a string-backed [Identifier] to an [AggregateId] using [Identifier.value].
 * When [this] is already an [AggregateId], returns the same instance.
 */
fun Identifier.toAggregateId(): AggregateId =
    when (this) {
        is AggregateId -> this
        else -> AggregateId(value)
    }
