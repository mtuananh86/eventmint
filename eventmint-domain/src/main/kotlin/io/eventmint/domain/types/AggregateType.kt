package io.eventmint.domain.types

/**
 * Type-safe aggregate classifier (e.g. backed by an enum in applications).
 */
interface AggregateType {
    fun name(): String
}
