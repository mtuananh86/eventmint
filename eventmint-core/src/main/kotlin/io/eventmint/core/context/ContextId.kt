package io.eventmint.core.context

import io.eventmint.core.types.ids.Identifier

/**
 * Context identity; used everywhere the framework needs a stable, typed key
 * for a bounded context's event source.
 *
 * Mirrors the intent of `AggregateId`: the framework treats it as a string-backed identity.
 */
data class ContextId(
    override val value: String,
) : Identifier {
    init {
        require(value.isNotBlank()) { "ContextId must not be blank" }
    }
}

fun ContextId.toDef() = ContextDefinition(id = this)

fun ContextId.toDef(name: String) = ContextDefinition(id = this, name = name)
