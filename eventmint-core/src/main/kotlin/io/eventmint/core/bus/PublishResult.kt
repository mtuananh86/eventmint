package io.eventmint.core.bus

/**
 * Result of a publish attempt.
 *
 * @property eventId Original logical event id from [EventMessage.id].
 * @property accepted Whether the provider accepted the publish.
 * @property brokerMessageId Optional provider-native message id.
 * @property metadata Provider-specific result metadata as string pairs.
 */
data class PublishResult(
    val eventId: String,
    val accepted: Boolean,
    val brokerMessageId: String? = null,
    val metadata: Map<String, String> = emptyMap(),
)
