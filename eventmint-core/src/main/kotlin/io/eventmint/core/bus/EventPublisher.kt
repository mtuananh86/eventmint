package io.eventmint.core.bus

/**
 * Publishes [EventMessage] values to an external bus.
 *
 * Default [publishBatch] sends in input order sequentially;
 * providers may override for native batching.
 */
interface EventPublisher : AutoCloseable {
    /**
     * Publish a single event.
     */
    suspend fun publish(
        event: EventMessage<*>,
        options: PublishOptions = NoPublishOptions,
    ): PublishResult

    /**
     * Publish multiple events in order using the default sequential [publish] implementation.
     */
    suspend fun publishBatch(
        events: List<EventMessage<*>>,
        options: PublishOptions = NoPublishOptions,
    ): List<PublishResult> = events.map { publish(it, options) }

    override fun close() {}
}
