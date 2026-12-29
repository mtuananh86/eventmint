package io.eventmint.core.bus

/**
 * Marker interface for producer-side options. Broker modules may define concrete subtypes.
 */
interface PublishOptions

/** Default no-op [PublishOptions] for APIs that require an instance. */
data object NoPublishOptions : PublishOptions

/**
 * Marker interface for consumer-side options. Broker modules may define concrete subtypes.
 *
 * Core does not define a universal concurrency or backpressure policy. Kafka, RabbitMQ, Redis
 * Streams, and other brokers express prefetch, max in-flight deliveries, handler concurrency,
 * retry concurrency, and ordering differently. Each adapter documents those fields on its own
 * [ConsumeOptions] type and states whether ordering is per message, key, partition, or
 * subscription. Callers size handler concurrency against database pools and other shared
 * resources.
 */
interface ConsumeOptions

/** Default no-op [ConsumeOptions] for APIs that require an instance. */
data object NoConsumeOptions : ConsumeOptions
