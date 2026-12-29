package io.eventmint.core.bus

/**
 * Subscription definition for consuming from an external bus.
 *
 * @property destination Destination to subscribe to.
 * @property mode Whether consumption is isolated ([FanOut]) or competing ([Shared]).
 * @property consumerId Optional logical consumer instance id.
 * @property eventTypes Application-level type filter:
 * - empty: deliver all event types the provider exposes for this subscription;
 * - non-empty: only deliver messages whose decoded [EventMessage.type] is in the set.
 *
 * Core does not require native broker filtering; providers may filter in the broker or client-side
 * after decoding.
 */
interface Subscription {
    val destination: String
    val mode: SubscriptionMode
    val consumerId: String?
    val eventTypes: Set<String>
}

/**
 * Default [Subscription] implementation with [FanOut] as the default [Subscription.mode].
 */
data class DefaultSubscription(
    override val destination: String,
    override val mode: SubscriptionMode = FanOut,
    override val consumerId: String? = null,
    override val eventTypes: Set<String> = emptySet(),
) : Subscription
