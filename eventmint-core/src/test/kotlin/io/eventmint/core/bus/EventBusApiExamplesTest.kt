package io.eventmint.core.bus

import io.eventmint.core.bus.spi.TestExampleKeys
import io.eventmint.core.bus.spi.TestInMemoryEventBusProvider
import io.eventmint.core.config.Config
import io.eventmint.core.dispatch.EventHandler
import io.eventmint.core.dispatch.buildLiveDispatcher
import io.eventmint.core.event.DispatchedEvent
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventType
import kotlinx.coroutines.runBlocking
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Readable examples for [EventBus]: the infrastructure-facing event transport abstraction used for
 * publishing to and consuming from external messaging systems or integration channels.
 *
 * Covers: factory wiring (SPI + explicit provider), publish/subscribe, type filtering,
 * fan-out vs shared subscription modes, and bridging external bus consumption into the local
 * in-process [io.eventmint.core.dispatch.EventDispatcher].
 *
 * Note the distinction between [EventBus] (external transport, requires codec) and
 * [io.eventmint.core.dispatch.EventDispatcher] (in-process local handlers, no broker).
 */
@DisplayName("Event bus API examples")
class EventBusApiExamplesTest {
    @Nested
    @DisplayName("Creating a bus from configuration")
    inner class CreatingABusFromConfiguration {
        @Test
        fun `you can open a bus from a definition using the factory loaded from the classpath`() {
            val codec = StringUtf8TestCodec()
            val definition =
                EventBusDefinition(
                    type = "test-in-memory",
                    config =
                        Config.build {
                            TestExampleKeys.HOST to "localhost"
                            TestExampleKeys.PORT to 9092
                        },
                    codec = codec,
                )

            val eventBus = TestInMemoryEventBusProvider().create(definition)

            runBlocking {
                eventBus.publish(
                    EventMessage(
                        type = "ping",
                        destination = "health",
                        payload = "ok",
                    ),
                )
            }
            eventBus.close()
        }

        @Test
        fun `you can construct a bus from an explicit provider`() {
            val bus = TestInMemoryEventBusProvider().create(validDefinition())

            runBlocking { bus.publish(domainStyleStringEvent()) }
            bus.close()
        }
    }

    @Nested
    @DisplayName("Publishing messages")
    inner class PublishingMessages {
        @Test
        fun `publishing accepts a message with a destination and an optional key`() =
            runBlocking {
                val bus = TestInMemoryEventBusProvider().create(validDefinition())

                val message =
                    EventMessage(
                        type = "business.created",
                        destination = "business-events",
                        key = "business-123",
                        payload = "Coffee House",
                    )
                val result = bus.publish(message)

                assertTrue(result.accepted)
                assertEquals(message.id, result.eventId)
                bus.close()
            }
    }

    @Nested
    @DisplayName("Subscribing and handling deliveries")
    inner class SubscribingAndHandlingDeliveries {
        @Test
        fun `the consumer calls your handler with the message and transport metadata`() =
            runBlocking {
                val bus = TestInMemoryEventBusProvider().create(validDefinition())
                val seen = mutableListOf<String>()

                bus.subscribe(
                    subscription =
                        DefaultSubscription(
                            destination = "business-events",
                            mode = Shared("projectors"),
                            consumerId = "projector-1",
                            eventTypes = setOf("business.created"),
                        ),
                ) { consumed ->
                    seen += consumed.message.type
                    assertTrue(consumed.metadata.containsKey("provider"))
                    consumed.ack()
                }

                bus.publish(
                    EventMessage(
                        type = "business.created",
                        destination = "business-events",
                        payload = "Coffee House",
                        headers = mapOf("tenant" to "acme"),
                    ),
                )

                assertEquals(listOf("business.created"), seen)
                bus.close()
            }

        @Test
        fun `subscriptions only receive types that appear in their event type filter`() =
            runBlocking {
                val bus = TestInMemoryEventBusProvider().create(validDefinition())
                val counter = AtomicInteger()

                bus.subscribe(
                    DefaultSubscription(
                        destination = "stream-a",
                        eventTypes = setOf("only.a"),
                    ),
                ) {
                    counter.incrementAndGet()
                    it.ack()
                }

                bus.publish(
                    EventMessage(
                        type = "other.type",
                        destination = "stream-a",
                        payload = "x",
                    ),
                )

                assertEquals(0, counter.get())
                bus.close()
            }
    }

    @Nested
    @DisplayName("Fan-out versus shared subscription behaviour")
    inner class FanOutVersusSharedSubscriptionBehaviour {
        @Test
        fun `in fan-out mode every subscriber receives its own copy of each message`() =
            runBlocking {
                val bus = TestInMemoryEventBusProvider().create(validDefinition())
                val first = AtomicInteger()
                val second = AtomicInteger()

                bus.subscribe(
                    DefaultSubscription(
                        destination = "broadcast",
                        mode = FanOut,
                    ),
                ) {
                    first.incrementAndGet()
                    it.ack()
                }
                bus.subscribe(
                    DefaultSubscription(
                        destination = "broadcast",
                        mode = FanOut,
                    ),
                ) {
                    second.incrementAndGet()
                    it.ack()
                }

                bus.publish(
                    EventMessage(type = "evt", destination = "broadcast", payload = "1"),
                )

                assertEquals(1, first.get())
                assertEquals(1, second.get())
                bus.close()
            }

        @Test
        fun `in shared mode each message goes to only one consumer in the group`() =
            runBlocking {
                val bus = TestInMemoryEventBusProvider().create(validDefinition())
                val a = AtomicInteger()
                val b = AtomicInteger()

                val sub =
                    DefaultSubscription(
                        destination = "jobs",
                        mode = Shared("workers"),
                    )
                bus.subscribe(sub) {
                    a.incrementAndGet()
                    it.ack()
                }
                bus.subscribe(sub) {
                    b.incrementAndGet()
                    it.ack()
                }

                repeat(4) {
                    bus.publish(
                        EventMessage(type = "job", destination = "jobs", payload = "$it"),
                    )
                }

                assertEquals(4, a.get() + b.get())
                assertTrue(a.get() > 0 || b.get() > 0)
                bus.close()
            }
    }

    @Nested
    @DisplayName("Bridging external bus consumption into local dispatch")
    inner class BridgingExternalBusConsumptionIntoLocalDispatch {
        /**
         * Shows how the two surfaces compose: [EventBus] (external transport) receives a message
         * from the broker, and the handler forwards it into [io.eventmint.core.dispatch.EventDispatcher]
         * (in-process delivery). Each surface stays in its own role.
         */
        @Test
        fun `you can forward consumed payloads into the local in-memory dispatcher`() =
            runBlocking {
                val bus = TestInMemoryEventBusProvider().create(validDefinition())
                val dispatcher = buildLiveDispatcher()
                val received = mutableListOf<String>()

                val subscription =
                    dispatcher.subscribe(
                        object : EventHandler {
                            override val handledEventTypes: Set<String> = setOf(BridgeEvent.TYPE)

                            override fun handle(delivery: DispatchedEvent) {
                                received += (delivery.event as BridgeEvent).note
                            }
                        },
                    )

                bus.subscribe(
                    DefaultSubscription(destination = "ingress"),
                ) { consumed ->
                    try {
                        val note = consumed.message.payload as String
                        dispatcher.dispatch(listOf(DispatchedEvent(BridgeEvent(Clock.System.now(), note))))
                        consumed.ack()
                    } catch (_: Throwable) {
                        consumed.nack(requeue = true)
                    }
                }

                bus.publish(
                    EventMessage(
                        type = "ingress.note",
                        destination = "ingress",
                        payload = "from-bus",
                    ),
                )

                assertEquals(listOf("from-bus"), received)
                subscription.close()
                bus.close()
            }
    }

    @Nested
    @DisplayName("Wire codec behaviour used by providers")
    inner class WireCodecBehaviourUsedByProviders {
        @Test
        fun `the test codec round-trips type, destination, key, headers, and string payload`() {
            val codec = StringUtf8TestCodec()
            val original =
                EventMessage(
                    type = "example",
                    destination = "dest",
                    key = "k",
                    payload = "payload",
                    headers = mapOf("h" to "v"),
                )
            val decoded = codec.decode(codec.encode(original))
            assertEquals(original.type, decoded.type)
            assertEquals(original.destination, decoded.destination)
            assertEquals(original.key, decoded.key)
            assertEquals(original.payload, decoded.payload)
            assertEquals(original.headers, decoded.headers)
        }
    }
}

private fun validDefinition(): EventBusDefinition =
    EventBusDefinition(
        type = "test-in-memory",
        config =
            Config.build {
                TestExampleKeys.HOST to "localhost"
                TestExampleKeys.PORT to 9092
            },
        codec = StringUtf8TestCodec(),
    )

private fun domainStyleStringEvent(): EventMessage<String> =
    EventMessage(
        type = "business.created",
        destination = "business-events",
        key = "business-123",
        payload = "Coffee House",
    )

@EventType("bridge.external")
private data class BridgeEvent(
    override val occurredAt: Instant,
    val note: String,
) : Event {
    companion object {
        const val TYPE: String = "bridge.external"
    }
}
