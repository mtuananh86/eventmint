package io.eventmint.core.bus.spi

import io.eventmint.core.bus.ConsumeOptions
import io.eventmint.core.bus.ConsumedEvent
import io.eventmint.core.bus.DefaultEventBus
import io.eventmint.core.bus.EventBus
import io.eventmint.core.bus.EventBusDefinition
import io.eventmint.core.bus.EventCodec
import io.eventmint.core.bus.EventConsumer
import io.eventmint.core.bus.EventMessage
import io.eventmint.core.bus.EventPublisher
import io.eventmint.core.bus.FanOut
import io.eventmint.core.bus.PublishOptions
import io.eventmint.core.bus.PublishResult
import io.eventmint.core.bus.Shared
import io.eventmint.core.bus.Subscription
import io.eventmint.core.config.ConfigKey
import io.eventmint.core.config.ConfigSpec
import io.eventmint.core.config.ConfigValidationError
import io.eventmint.core.config.ConfigValidationResult
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.MapEventMetadata
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger

/**
 * Test-only [EventBusProvider] registered via Java SPI for integration-style tests.
 *
 * Delivers messages in-process using [FanOut] (every matching subscription receives each message)
 * or [Shared] (one competing consumer per shared name per destination, round-robin).
 */
class TestInMemoryEventBusProvider {
    val type: String = "test-in-memory"

    fun configSpec(): ConfigSpec =
        ConfigSpec(
            keys = listOf(
                TestExampleKeys.HOST,
                TestExampleKeys.PORT,
            ),
        )

    fun validate(definition: EventBusDefinition): ConfigValidationResult {
        val errors = mutableListOf<ConfigValidationError>()
        val config = definition.config

        try {
            config.require(TestExampleKeys.HOST)
        } catch (e: Exception) {
            errors += ConfigValidationError(TestExampleKeys.HOST.name, e.message ?: "Invalid host")
        }

        try {
            val port = config.require(TestExampleKeys.PORT)
            if (port <= 0) {
                errors += ConfigValidationError(TestExampleKeys.PORT.name, "Port must be positive")
            }
        } catch (e: Exception) {
            errors += ConfigValidationError(TestExampleKeys.PORT.name, e.message ?: "Invalid port")
        }

        return if (errors.isEmpty()) {
            ConfigValidationResult.valid()
        } else {
            ConfigValidationResult.invalid(errors)
        }
    }

    fun create(definition: EventBusDefinition): EventBus {
        val runtime = InMemoryEventBusRuntime(definition.codec)
        return DefaultEventBus(
            InMemoryEventProducer(runtime),
            InMemoryEventConsumer(runtime),
        )
    }
}

/** Example [ConfigKey] constants used by [TestInMemoryEventBusProvider]. */
object TestExampleKeys {
    val HOST =
        ConfigKey.ofString("host", "localhost")
            .withDescription("Hostname or IP address of the target server")

    val PORT =
        ConfigKey.ofInt("port", 8080)
            .withDescription("TCP port the server listens on")
}

private class InMemoryEventBusRuntime(
    val codec: EventCodec,
) {
    private val slots = CopyOnWriteArrayList<SubscriptionSlot>()
    private val sharedRoundRobin = ConcurrentHashMap<String, AtomicInteger>()

    fun register(
        subscription: Subscription,
        handler: suspend (ConsumedEvent) -> Unit,
    ) {
        slots.add(SubscriptionSlot(subscription, handler))
    }

    fun clear() {
        slots.clear()
    }

    suspend fun dispatch(event: EventMessage<*>) {
        val matching = slots.filter { it.matches(event) }
        if (matching.isEmpty()) return

        val fanOut = matching.filter { it.subscription.mode is FanOut }
        for (slot in fanOut) {
            slot.deliver(event)
        }

        val shared = matching.filter { it.subscription.mode is Shared }
        val groups = shared.groupBy { it.sharedGroupKey() }
        for ((_, groupSlots) in groups) {
            if (groupSlots.isEmpty()) continue
            val key = groupSlots.first().sharedGroupKey()
            val idx =
                sharedRoundRobin
                    .computeIfAbsent(key) { AtomicInteger(0) }
                    .getAndIncrement() % groupSlots.size
            groupSlots[idx].deliver(event)
        }

        val other = matching.filter { it.subscription.mode !is FanOut && it.subscription.mode !is Shared }
        for (slot in other) {
            slot.deliver(event)
        }
    }

    private data class SubscriptionSlot(
        val subscription: Subscription,
        val handler: suspend (ConsumedEvent) -> Unit,
    ) {
        fun matches(event: EventMessage<*>): Boolean {
            if (subscription.destination != event.destination) return false
            val types = subscription.eventTypes
            return types.isEmpty() || event.type in types
        }

        fun sharedGroupKey(): String {
            val destPart =
                subscription.destination
            val mode = subscription.mode
            val modePart =
                when (mode) {
                    is Shared -> "shared:${mode.name}"
                    else -> mode::class.simpleName ?: "mode"
                }
            return "$destPart|$modePart"
        }

        suspend fun deliver(event: EventMessage<*>) {
            val message = event.eraseToAny()
            val consumed =
                object : ConsumedEvent {
                    override val message: EventMessage<Any> = message
                    override val metadata: Map<String, String> =
                        mapOf("provider" to "test-in-memory")

                    override suspend fun ack() {}

                    override suspend fun nack(requeue: Boolean) {}
                }
            handler(consumed)
        }
    }
}

private class InMemoryEventProducer(
    private val runtime: InMemoryEventBusRuntime,
) : EventPublisher {
    override suspend fun publish(
        event: EventMessage<*>,
        options: PublishOptions,
    ): PublishResult {
        runtime.codec.encode(event)
        runtime.dispatch(event)
        return PublishResult(eventId = event.id, accepted = true)
    }

    override fun close() {}
}

private class InMemoryEventConsumer(
    private val runtime: InMemoryEventBusRuntime,
) : EventConsumer {
    override suspend fun subscribe(
        subscription: Subscription,
        options: ConsumeOptions,
        handler: suspend (ConsumedEvent) -> Unit,
    ) {
        runtime.register(subscription, handler)
    }

    override fun close() {
        runtime.clear()
    }
}

@Suppress("UNCHECKED_CAST")
private fun <T : Any> EventMessage<T>.eraseToAny(): EventMessage<Any> = this as EventMessage<Any>
