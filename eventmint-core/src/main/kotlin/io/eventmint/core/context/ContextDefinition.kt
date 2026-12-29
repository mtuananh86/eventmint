package io.eventmint.core.context

import io.eventmint.core.config.Config
import io.eventmint.core.config.ConfigKey

/**
 * Immutable configuration for a context (bounded event source).
 *
 * Placed in `eventmint-core` so it can be reused across modules without introducing
 * dependencies on event-domain types.
 *
 * [id] is the stable technical identifier (e.g. a UUID) used as a checkpoint/store key.
 * [name] is the human-readable label displayed in logs, consoles, and DB records.
 *
 * Extensible via [config] keyed by [ConfigKey]. Typed access is provided by [Config]:
 * ```
 * val region: String? = definition.config[MyContextKeys.REGION]
 * val timeout: Long   = definition.config.require(MyContextKeys.TIMEOUT_MS)
 * ```
 */
data class ContextDefinition(
    val id: ContextId,
    val name: String = id.value,
    val config: Config = Config.empty(),
) {
    init {
        require(id.value.isNotBlank()) { "ContextId must not be blank" }
        require(name.isNotBlank()) { "Context name must not be blank" }
    }
}
