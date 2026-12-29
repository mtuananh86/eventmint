package io.eventmint.core.bus

/**
 * Infrastructure-facing event transport abstraction.
 *
 * Used for publishing to and consuming from external messaging systems or integration channels
 * (message brokers, queues, topics, streams). Combines [EventPublisher] and [EventConsumer] into
 * one facade; payloads cross a wire boundary and require an [EventCodec].
 *
 * This is distinct from:
 * - **[io.eventmint.core.dispatch.EventDispatcher]** — in-process local dispatch with no broker or codec.
 * - **[io.eventmint.cqrs.projection.Projector]** — CQRS read-model consumer with replay and checkpointing.
 *
 * [DefaultEventBus] forwards publish and subscribe operations to the underlying components and
 * closes both sides from [close]. Applications construct the bus explicitly.
 */
interface EventBus :
    EventPublisher,
    EventConsumer {
    /**
     * Resolves the inherited default [close] implementations from [EventPublisher] and [EventConsumer].
     * Concrete types such as [DefaultEventBus] override to release both resources.
     */
    override fun close() {}
}

/**
 * Default [EventBus] that delegates publish and subscribe to the
 * given [publisher] and [consumer], and closes them in order on [close].
 */
class DefaultEventBus(
    private val publisher: EventPublisher,
    private val consumer: EventConsumer,
) : EventBus {
    override suspend fun publish(
        event: EventMessage<*>,
        options: PublishOptions,
    ): PublishResult = publisher.publish(event, options)

    override suspend fun publishBatch(
        events: List<EventMessage<*>>,
        options: PublishOptions,
    ): List<PublishResult> = publisher.publishBatch(events, options)

    override suspend fun subscribe(
        subscription: Subscription,
        options: ConsumeOptions,
        handler: suspend (ConsumedEvent) -> Unit,
    ) {
        consumer.subscribe(subscription, options, handler)
    }

    override fun close() {
        try {
            publisher.close()
        } finally {
            consumer.close()
        }
    }
}
