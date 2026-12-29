package io.eventmint.core.dispatch

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.DispatchedEvent
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventRecord
import io.eventmint.core.event.EventType
import io.eventmint.core.types.ids.EventId
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import org.junit.jupiter.api.Nested
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * [InMemoryEventDispatcher] via [buildLiveDispatcher]: in-process event dispatch for local handlers
 * reacting to events inside the same runtime — no broker, no network.
 *
 * Covers: synchronous delivery, type-based routing, registration order, subscription lifecycle,
 * and fail-fast batch semantics.
 */
class InMemoryEventDispatcherTest {
    @Nested
    inner class DeliveryBasics {
        @Test
        fun `dispatch delivers DispatchedEvent to subscribers`() {
            val dispatcher = buildLiveDispatcher()
            val received = mutableListOf<DispatchedEvent>()
            val sub =
                dispatcher.subscribe(
                    object : EventHandler {
                        override val handledEventTypes: Set<String> = setOf(BusTestEvent.TYPE)

                        override fun handle(delivery: DispatchedEvent) {
                            received += delivery
                        }
                    },
                )

            val event = busTestEvent(payload = 42)
            dispatcher.dispatch(listOf(DispatchedEvent(event)))

            assertEquals(1, received.size)
            assertEquals(42, (received.single().event as BusTestEvent).payload)
            sub.close()
        }

        @Test
        fun `dispatch with metadata uses the dispatched event record`() {
            val dispatcher = buildLiveDispatcher()
            val received = mutableListOf<DispatchedEvent>()
            val sub =
                dispatcher.subscribe(
                    object : EventHandler {
                        override val handledEventTypes: Set<String> = setOf(BusTestEvent.TYPE)

                        override fun handle(delivery: DispatchedEvent) {
                            received += delivery
                        }
                    },
                )

            val event = busTestEvent(payload = 7)
            dispatcher.dispatch(listOf(DispatchedEvent(event)))

            val d = received.single()
            assertEquals(7, (d.event as BusTestEvent).payload)
            sub.close()
        }

        @Test
        fun `dispatch batch delivers each matching delivery in order`() {
            val dispatcher = buildLiveDispatcher()
            val seen = mutableListOf<Int>()
            val sub =
                dispatcher.subscribe(
                    object : EventHandler {
                        override val handledEventTypes: Set<String> = setOf(BusTestEvent.TYPE)

                        override fun handle(delivery: DispatchedEvent) {
                            seen += (delivery.event as BusTestEvent).payload
                        }
                    },
                )

            val e1 = busTestEvent(payload = 1)
            val e2 = busTestEvent(payload = 2)
            dispatcher.dispatch(
                listOf(
                    DispatchedEvent(e1),
                    DispatchedEvent(e2),
                ),
            )

            assertEquals(listOf(1, 2), seen)
            sub.close()
        }

        @Test
        fun `two subscribers for same type each receive same dispatch in registration order`() {
            val dispatcher = buildLiveDispatcher()
            val order = mutableListOf<String>()
            val subA =
                dispatcher.subscribe(
                    object : EventHandler {
                        override val handledEventTypes: Set<String> = setOf(BusTestEvent.TYPE)

                        override fun handle(delivery: DispatchedEvent) {
                            order += "A"
                        }
                    },
                )
            val subB =
                dispatcher.subscribe(
                    object : EventHandler {
                        override val handledEventTypes: Set<String> = setOf(BusTestEvent.TYPE)

                        override fun handle(delivery: DispatchedEvent) {
                            order += "B"
                        }
                    },
                )

            dispatcher.dispatch(listOf(DispatchedEvent(busTestEvent(payload = 99))))

            assertEquals(listOf("A", "B"), order)
            subA.close()
            subB.close()
        }
    }

    @Nested
    inner class TypeFiltering {
        @Test
        fun `subscriber for other type does not receive event`() {
            val dispatcher = buildLiveDispatcher()
            val handled = AtomicInteger(0)
            val subscription = dispatcher.subscribe(countingHandler(handled))

            dispatcher.dispatch(listOf(DispatchedEvent(otherBusEvent(payload = 1))))
            assertEquals(0, handled.get(), "handler should not run for unrelated event type")
            subscription.close()
        }
    }

    @Nested
    inner class SubscriptionLifecycle {
        @Test
        fun `after close dispatch does not invoke handler`() {
            val dispatcher = buildLiveDispatcher()
            val handled = AtomicInteger(0)
            val subscription = dispatcher.subscribe(countingHandler(handled))
            subscription.close()

            dispatcher.dispatch(listOf(DispatchedEvent(busTestEvent(payload = 1))))
            assertEquals(0, handled.get())
        }

        @Test
        fun `close is idempotent`() {
            val dispatcher = buildLiveDispatcher()
            val subscription = dispatcher.subscribe(countingHandler(AtomicInteger(0)))
            subscription.close()
            subscription.close()
        }
    }

    @Nested
    inner class FailFast {
        @Test
        fun `first handler exception aborts remaining handlers and deliveries`() {
            val dispatcher = buildLiveDispatcher()
            dispatcher.subscribe(
                object : EventHandler {
                    override val handledEventTypes: Set<String> = setOf(BusTestEvent.TYPE)

                    override fun handle(delivery: DispatchedEvent) {
                        error("fail")
                    }
                },
            )
            val second = AtomicInteger(0)
            dispatcher.subscribe(
                object : EventHandler {
                    override val handledEventTypes: Set<String> = setOf(BusTestEvent.TYPE)

                    override fun handle(delivery: DispatchedEvent) {
                        second.incrementAndGet()
                    }
                },
            )

            assertFailsWith<IllegalStateException> {
                dispatcher.dispatch(
                    listOf(
                        DispatchedEvent(busTestEvent(1)),
                        DispatchedEvent(busTestEvent(2)),
                    ),
                )
            }
            assertEquals(0, second.get())
        }
    }

    private fun busTestEvent(payload: Int) =
        BusTestEvent(Clock.System.now(), payload)

    private fun otherBusEvent(payload: Int) =
        OtherTypeEvent(Clock.System.now(), payload)

    private fun testRecordFor(event: BusTestEvent) =
        EventRecord(
            position = 1L,
            id = EventId.randomId(),
            type = BusTestEvent.TYPE,
            contextId = ContextId("ctx"),
            occurredAt = event.occurredAt,
            payload = "{}",
            metadata = "{}",
        )

    private fun countingHandler(counter: AtomicInteger): EventHandler =
        object : EventHandler {
            override val handledEventTypes: Set<String> = setOf(BusTestEvent.TYPE)

            override fun handle(delivery: DispatchedEvent) {
                counter.incrementAndGet()
            }
        }
}

@EventType("bus.test")
private data class BusTestEvent(
    override val occurredAt: Instant,
    val payload: Int,
) : Event {
    companion object {
        const val TYPE = "bus.test"
    }
}

@EventType("other.bus.type")
private data class OtherTypeEvent(
    override val occurredAt: Instant,
    val payload: Int,
) : Event
