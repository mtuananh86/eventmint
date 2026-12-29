package io.eventmint.core.bus

import io.eventmint.core.config.Config

/**
 * Startup wiring for one [EventBus].
 *
 * @property type Provider type id (for example `"kafka"`). Applications construct the matching bus
 * explicitly; EventMint does not discover buses from the classpath.
 * @property config Startup configuration using [io.eventmint.core.config.Config].
 * @property codec Encode/decode boundary for wire messages.
 */
data class EventBusDefinition(
    val type: String,
    val config: Config,
    val codec: EventCodec,
)
