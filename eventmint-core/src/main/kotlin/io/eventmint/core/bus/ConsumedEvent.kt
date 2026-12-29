package io.eventmint.core.bus

/**
 * A consumed event with acknowledgement hooks.
 *
 * Logical headers live on [message]; transport read metadata lives in [metadata] only.
 *
 * [ack] and [nack] are **suspend** by design. Blocking providers should bridge internally;
 * the public core contract stays non-blocking from the caller’s perspective when used with coroutines.
 */
interface ConsumedEvent {
    val message: EventMessage<Any>
    val metadata: Map<String, String>

    suspend fun ack()

    suspend fun nack(requeue: Boolean = true)
}
