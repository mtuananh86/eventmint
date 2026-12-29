package io.eventmint.core.bus

/**
 * Subscribes to an external bus using a callback per delivery.
 *
 * **Lifecycle**
 * - Each [subscribe] call creates an **independent** consumption session; sessions are not merged implicitly.
 * - [close] should end every session owned by this consumer instance.
 *
 * Providers may document stricter limits but must not silently merge or replace sessions.
 */
interface EventConsumer : AutoCloseable {
    /**
     * Start a consumption session for [subscription] and invoke [handler] for each matching [ConsumedEvent].
     *
     * Implementations should document whether this suspends until the session ends or returns after registration.
     * Broker-specific [ConsumeOptions] carry prefetch, in-flight limits, and handler concurrency.
     * Core leaves those controls to the adapter.
     */
    suspend fun subscribe(
        subscription: Subscription,
        options: ConsumeOptions = NoConsumeOptions,
        handler: suspend (ConsumedEvent) -> Unit,
    )

    override fun close() {}
}
