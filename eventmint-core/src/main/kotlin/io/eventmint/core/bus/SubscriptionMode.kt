package io.eventmint.core.bus

/**
 * How consumption is shared or isolated for a [Subscription].
 *
 * Providers map these modes to native concepts such as consumer groups, shared subscriptions,
 * queue worker pools, or independent listeners.
 */
interface SubscriptionMode

/**
 * Independent fan-out style consumption: each subscription receives its own copy of the stream
 * where the broker supports that model.
 */
data object FanOut : SubscriptionMode

/**
 * Shared, competing-consumer style mode under one logical name.
 *
 * @property name Logical shared subscription or group name.
 */
data class Shared(
    val name: String,
) : SubscriptionMode
