package io.eventmint.cqrs.projection

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.EventRecord
import io.eventmint.core.event.EventType
import io.eventmint.core.event.MapEventMetadata
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.core.types.ids.EventId
import io.eventmint.cqrs.projection.checkpoint.EventLogCheckpointState
import io.eventmint.cqrs.projection.checkpoint.InMemoryCheckpointStore
import io.eventmint.cqrs.projection.engine.DefaultProjectionEngine
import io.eventmint.cqrs.projection.source.CheckpointedEventSource
import io.eventmint.cqrs.projection.source.EventStream
import io.eventmint.cqrs.types.ids.EventSourceId
import io.eventmint.cqrs.types.ids.ProjectorId
import kotlinx.coroutines.runBlocking
import kotlinx.datetime.Instant
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * [buildEventHandler] / [ProjectorHandlerScope] / [ProjectorEventDispatcher]:
 * registration, routing, replay flag, duplicate detection, and full projector wiring.
 */
class ProjectorEventHandlerDSLTest {
    // ── Test domain events ────────────────────────────────────────────────────

    @EventType("OrderPlaced")
    data class OrderPlaced(
        val orderId: String,
        override val occurredAt: Instant,
    ) : Event

    @EventType("OrderCancelled")
    data class OrderCancelled(
        val orderId: String,
        override val occurredAt: Instant,
    ) : Event

    @EventType("OrderShipped")
    data class OrderShipped(
        val orderId: String,
        override val occurredAt: Instant,
    ) : Event

    // Intentionally has no @EventType — used to verify early failure.
    data class NoAnnotationEvent(
        override val occurredAt: Instant,
    ) : Event

    // ── Helper ────────────────────────────────────────────────────────────────

    private fun delivery(
        event: Event,
        replay: Boolean = false,
        cursor: Long = 0L,
    ): ProjectedEvent =
        ProjectedEvent(
            event = event,
            contextId = ContextId("test"),
            position = cursor,
            replay = replay,
        )

    private val now = Instant.fromEpochMilliseconds(1_000_000L)

    // ── 1. Registration and handledEventTypes ─────────────────────────────────

    @Nested
    inner class Registration {
        @Test
        fun `handledEventTypes contains the type strings of all registered event classes`() {
            val dispatcher = buildEventHandler {
                handle<OrderPlaced> { _ -> }
                handle<OrderCancelled> { _: OrderCancelled, _: Boolean -> }
            }

            assertEquals(setOf("OrderPlaced", "OrderCancelled"), dispatcher.handledEventTypes)
        }

        @Test
        fun `single handler registration produces one-element handledEventTypes`() {
            val dispatcher = buildEventHandler {
                handle<OrderPlaced> { _ -> }
            }

            assertEquals(setOf("OrderPlaced"), dispatcher.handledEventTypes)
        }

        @Test
        fun `duplicate handler registration throws immediately with clear message`() {
            val ex = assertFailsWith<IllegalStateException> {
                buildEventHandler {
                    handle<OrderPlaced> { _ -> }
                    handle<OrderPlaced> { _ -> } // duplicate
                }
            }

            assertTrue(
                ex.message?.contains("OrderPlaced") == true,
                "exception message should identify the duplicate type",
            )
        }

        @Test
        fun `registering event class without @EventType throws at construction time`() {
            // Failure must happen at handle() time, not at the first dispatch call.
            assertFailsWith<IllegalStateException> {
                buildEventHandler {
                    @Suppress("UNCHECKED_CAST")
                    (this as ProjectorHandlerScope).registerEventOnly(
                        NoAnnotationEvent::class,
                    ) { _ -> }
                }
            }
        }
    }

    // ── 2. Routing ────────────────────────────────────────────────────────────

    @Nested
    inner class Routing {
        @Test
        fun `dispatch routes delivery to the correct typed handler`() {
            val received = mutableListOf<String>()
            val dispatcher = buildEventHandler {
                handle<OrderPlaced> { e -> received += "placed:${e.orderId}" }
                handle<OrderCancelled> { e -> received += "cancelled:${e.orderId}" }
            }

            dispatcher.dispatch(listOf(delivery(OrderPlaced("o-1", now))))
            dispatcher.dispatch(listOf(delivery(OrderCancelled("o-2", now))))

            assertEquals(listOf("placed:o-1", "cancelled:o-2"), received)
        }

        @Test
        fun `dispatch ignores deliveries whose event type has no registered handler`() {
            val received = mutableListOf<String>()
            val dispatcher = buildEventHandler {
                handle<OrderPlaced> { e -> received += e.orderId }
            }

            dispatcher.dispatch(listOf(delivery(OrderShipped("o-3", now)))) // no handler registered

            assertTrue(received.isEmpty(), "unregistered event type must be silently skipped")
        }

        @Test
        fun `dispatch routes multiple event types independently in a batch`() {
            val received = mutableListOf<String>()
            val dispatcher = buildEventHandler {
                handle<OrderPlaced> { e -> received += "placed:${e.orderId}" }
                handle<OrderCancelled> { e -> received += "cancelled:${e.orderId}" }
                handle<OrderShipped> { e -> received += "shipped:${e.orderId}" }
            }

            listOf(
                delivery(OrderPlaced("o-1", now)),
                delivery(OrderShipped("o-1", now)),
                delivery(OrderCancelled("o-2", now)),
                delivery(OrderPlaced("o-3", now)),
            ).let { dispatcher.dispatch(it) }

            assertEquals(
                listOf("placed:o-1", "shipped:o-1", "cancelled:o-2", "placed:o-3"),
                received,
            )
        }
    }

    // ── 3. Replay flag ────────────────────────────────────────────────────────

    @Nested
    inner class ReplayFlag {
        @Test
        fun `event-only handler receives event without replay flag`() {
            val received = mutableListOf<String>()
            val dispatcher = buildEventHandler {
                handle<OrderPlaced> { e -> received += e.orderId }
            }

            dispatcher.dispatch(listOf(delivery(OrderPlaced("o-1", now), replay = true)))
            dispatcher.dispatch(listOf(delivery(OrderPlaced("o-2", now), replay = false)))

            // Both deliveries are routed regardless of the replay flag.
            assertEquals(listOf("o-1", "o-2"), received)
        }

        @Test
        fun `event-and-replay handler receives correct replay flag for each delivery`() {
            val received = mutableListOf<Pair<String, Boolean>>()
            val dispatcher = buildEventHandler {
                handle<OrderPlaced> { e: OrderPlaced, replay: Boolean -> received += e.orderId to replay }
            }

            dispatcher.dispatch(listOf(delivery(OrderPlaced("o-1", now), replay = true)))
            dispatcher.dispatch(listOf(delivery(OrderPlaced("o-2", now), replay = false)))

            assertEquals(listOf("o-1" to true, "o-2" to false), received)
        }

        @Test
        fun `mixed handler shapes coexist for different event types`() {
            val eventOnly = mutableListOf<String>()
            val withReplay = mutableListOf<Pair<String, Boolean>>()

            val dispatcher = buildEventHandler {
                handle<OrderPlaced> { e -> eventOnly += e.orderId }
                handle<OrderCancelled> { e: OrderCancelled, replay: Boolean -> withReplay += e.orderId to replay }
            }

            dispatcher.dispatch(listOf(delivery(OrderPlaced("o-1", now), replay = true)))
            dispatcher.dispatch(listOf(delivery(OrderCancelled("o-2", now), replay = true)))
            dispatcher.dispatch(listOf(delivery(OrderCancelled("o-3", now), replay = false)))

            assertEquals(listOf("o-1"), eventOnly)
            assertEquals(listOf("o-2" to true, "o-3" to false), withReplay)
        }
    }

    // ── 4. Full projector wiring demo ─────────────────────────────────────────

    /**
     * Demonstrates the full OrderProjector-style wiring:
     *
     * 1. [buildEventHandler] builds a dispatcher with typed handlers.
     * 2. [ProjectorEventDispatcher.handledEventTypes] drives [ProjectorDefinition.eventSelector].
     * 3. [Projector.project] iterates the batch and calls [ProjectorEventDispatcher.dispatch].
     * 4. The whole projector runs under [DefaultProjectionEngine].
     *
     * This is the primary usage contract and the pattern callers should follow.
     */
    @Nested
    inner class FullProjectorWiring {
        @Test
        fun `projector using buildEventHandler processes matching events and ignores others`() = runBlocking {
            val contextId = ContextId("d1e2f3a4-ctx0-0000-0000-000000000001")
            val projectorId = ProjectorId("e5f6a7b8-proj-0000-0000-000000000001")

            // ── In-memory read model ───────────────────────────────────────────
            val placedOrders = mutableListOf<String>()
            val cancelledOrders = mutableListOf<Pair<String, Boolean>>()

            // ── Projector wired with buildEventHandler ────────────────────────
            val projector = object : Projector {
                private val dispatcher = buildEventHandler {
                    handle<OrderPlaced> { e ->
                        placedOrders += e.orderId
                    }
                    handle<OrderCancelled> { e: OrderCancelled, replay: Boolean ->
                        cancelledOrders += e.orderId to replay
                    }
                    // OrderShipped is intentionally not registered — the runner will not
                    // even fetch it because eventSelector excludes it.
                }

                override val definition = ProjectorDefinition(
                    id = projectorId,
                    contextId = contextId,
                    name = "Order Read Model",
                    // eventSelector is derived automatically from the registered handlers.
                    eventSelector = EventSelector.Types(dispatcher.handledEventTypes),
                )

                override suspend fun project(events: List<ProjectedEvent>) {
                    dispatcher.dispatch(events)
                }
            }

            // ── Source with mixed event types ──────────────────────────────────
            val events = listOf(
                eventRecord(contextId, 1L, "OrderPlaced"),
                eventRecord(contextId, 2L, "OrderShipped"), // unregistered; skipped by source
                eventRecord(contextId, 3L, "OrderCancelled"),
                eventRecord(contextId, 4L, "OrderPlaced"),
                eventRecord(contextId, 5L, "OrderShipped"), // unregistered
            )
            val source = MockSourceWithTypedEvents(events, contextId)

            val store = InMemoryCheckpointStore<EventLogCheckpointState>()
            DefaultProjectionEngine(
                projector = projector,
                source = source,
                checkpoints = store,
                initialState = EventLogCheckpointState.factory(),
            ).replay()

            // ── Verify routing ─────────────────────────────────────────────────
            assertEquals(
                listOf("o-1", "o-4"),
                placedOrders,
                "only OrderPlaced events should reach the placed-orders handler",
            )
            assertEquals(
                listOf("o-3" to true),
                cancelledOrders,
                "only OrderCancelled events should reach the cancelled-orders handler",
            )

            // Checkpoint advances to tail (5) even though positions 2 and 5 were skipped.
            val cp = store.load(projectorId, contextId)!!
            assertEquals(5L, cp.lastProcessedPosition)
        }

        @Test
        fun `replay flag is correctly set for events processed before and after checkpoint`() = runBlocking {
            val contextId = ContextId("d1e2f3a4-ctx0-0000-0000-000000000002")
            val projectorId = ProjectorId("e5f6a7b8-proj-0000-0000-000000000002")

            val seen = mutableListOf<Pair<String, Boolean>>()

            val projector = object : Projector {
                private val dispatcher = buildEventHandler {
                    handle<OrderPlaced> { e: OrderPlaced, replay: Boolean -> seen += e.orderId to replay }
                }

                override val definition = ProjectorDefinition(
                    id = projectorId,
                    contextId = contextId,
                    name = "Order Replay Demo",
                    eventSelector = EventSelector.Types(dispatcher.handledEventTypes),
                )

                override suspend fun project(events: List<ProjectedEvent>) {
                    dispatcher.dispatch(events)
                }
            }

            val events = listOf(
                eventRecord(contextId, 1L, "OrderPlaced"),
                eventRecord(contextId, 2L, "OrderPlaced"),
                eventRecord(contextId, 3L, "OrderPlaced"),
            )
            val source = MockSourceWithTypedEvents(events, contextId)

            // Seed a checkpoint: positions 1-2 were already seen, max watermark = 2.
            // This means positions 1-2 should be replay=true, position 3 should be replay=false.
            val store = InMemoryCheckpointStore<EventLogCheckpointState>()
            store.save(
                projectorId,
                contextId,
                EventLogCheckpointState(lastProcessedPosition = 0L, maxProcessedPosition = 2L),
            )

            DefaultProjectionEngine(
                projector = projector,
                source = source,
                checkpoints = store,
                initialState = EventLogCheckpointState.factory(),
            ).replay()

            assertEquals(
                listOf("o-1" to true, "o-2" to true, "o-3" to false),
                seen,
                "events at positions <= maxProcessedPosition are replay=true; others are replay=false",
            )
        }
    }

    // ── Test infrastructure ───────────────────────────────────────────────────

    private fun eventRecord(contextId: ContextId, position: Long, type: String): EventRecord =
        EventRecord(
            id = EventId("e-$position"),
            type = type,
            contextId = contextId,
            occurredAt = Instant.fromEpochMilliseconds(position),
            position = position,
            payload = "{}",
            metadata = "{}",
        )

    /**
     * A mock event source that decodes [EventRecord] into the test domain event objects.
     * The replay stream filters by [ProjectorDefinition.eventSelector], so only types the
     * projector registered are delivered — demonstrating that [buildEventHandler] + the runner
     * work together without any manual type filtering in the projector body.
     */
    private inner class MockSourceWithTypedEvents(
        private val events: List<EventRecord>,
        private val contextId: ContextId,
    ) : CheckpointedEventSource {
        override val id: EventSourceId = EventSourceId(contextId.value)

        override suspend fun firstCursor(definition: ProjectorDefinition): Long = 0L

        override suspend fun lastCursor(definition: ProjectorDefinition): Long =
            events.maxOfOrNull { it.position } ?: 0L

        override suspend fun replay(
            definition: ProjectorDefinition,
            from: Long,
            to: Long,
            metadata: EventMetadata,
        ): EventStream {
            val selector = definition.eventSelector
            val matching = events
                .filter { record ->
                    val pos = record.position
                    pos > from && pos <= to && selector.matches(record.type)
                }
                .sortedBy { it.position }
            return PagedStream(matching, definition.batchSize)
        }

        override suspend fun sync(
            definition: ProjectorDefinition,
            cursor: Long?,
            metadata: EventMetadata,
        ): EventStream =
            object : EventStream {
                override suspend fun receive(): List<ProjectedEvent>? = null
            }

        private fun decode(record: EventRecord): Event {
            val pos = record.position
            return when (record.type) {
                "OrderPlaced" -> OrderPlaced("o-$pos", record.occurredAt)
                "OrderCancelled" -> OrderCancelled("o-$pos", record.occurredAt)
                "OrderShipped" -> OrderShipped("o-$pos", record.occurredAt)
                else -> error("Unknown event type: ${record.type}")
            }
        }

        private inner class PagedStream(
            private val records: List<EventRecord>,
            private val pageSize: Int,
        ) : EventStream {
            private var offset = 0

            override suspend fun receive(): List<ProjectedEvent>? {
                if (offset >= records.size) return null
                val page = records.drop(offset).take(pageSize)
                offset += page.size
                return page.map { record ->
                    ProjectedEvent(
                        event = decode(record),
                        contextId = contextId,
                        position = record.position,
                        replay = false,
                    )
                }
            }
        }
    }
}
