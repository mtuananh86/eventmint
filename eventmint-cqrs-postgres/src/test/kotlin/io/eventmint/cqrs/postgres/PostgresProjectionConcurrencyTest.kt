package io.eventmint.cqrs.postgres

import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.CompositeProjector
import io.eventmint.cqrs.projection.EventSelector
import io.eventmint.cqrs.projection.ProjectionRole
import io.eventmint.cqrs.projection.ProjectorDefinition
import io.eventmint.cqrs.projection.ProjectorEntry
import io.eventmint.cqrs.projection.ProjectorRunPolicy
import io.eventmint.cqrs.projection.SingleSourceProjector
import io.eventmint.cqrs.types.ids.ProjectorId
import io.eventmint.eventlog.postgres.TestContext
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Nested
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.time.Duration.Companion.milliseconds

/**
 * Concurrent writers and projectors against real Postgres.
 * Per-context and global logs each have their own group because lock scope and read scope differ.
 */
class PostgresProjectionConcurrencyTest {
    private val order = TestContext.Order
    private val product = TestContext.Product
    private val customer = TestContext.Customer
    private val orderProjectorId = ProjectorId("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0")
    private val productProjectorId = ProjectorId("1a2b3c4d-5e6f-7081-92a3-b4c5d6e7f809")

    @BeforeTest
    fun clearLog() {
        PostgresProjectionTestSupport.clearLog()
    }

    @Nested
    inner class PerContext {
        private val driver = PostgresProjectionTestSupport.driver(EventLogTopology.PerContext)

        @Test
        fun `two context projectors catch up together without sharing checkpoints`() = runBlocking {
            // Per-context writers use separate log locks, so both projectors can drain at once.
            PostgresProjectionTestSupport.createStream(driver, order, count = 3, suffix = "order")
            PostgresProjectionTestSupport.createStream(driver, product, count = 2, suffix = "product")
            val orderHandled = AtomicInteger(0)
            val productHandled = AtomicInteger(0)

            val orderRun = async(Dispatchers.Default) {
                driver.eventLogEngine(
                    PostgresProjectionTestSupport.countingProjector(order, orderHandled, orderProjectorId),
                    order.id,
                ).replay()
            }
            val productRun = async(Dispatchers.Default) {
                driver.eventLogEngine(
                    PostgresProjectionTestSupport.countingProjector(product, productHandled, productProjectorId),
                    product.id,
                ).replay()
            }
            orderRun.await()
            productRun.await()

            assertEquals(3, orderHandled.get())
            assertEquals(2, productHandled.get())
            // Shared sequence positions: Product's checkpoint stores its highest log position.
            val orderTail = driver.source(order.id, EventLogTopology.PerContext)
                .lastCursor(ProjectorDefinition(orderProjectorId, order.id, name = "orders"))
            val productTail = driver.source(product.id, EventLogTopology.PerContext)
                .lastCursor(ProjectorDefinition(productProjectorId, product.id, name = "products"))
            assertEquals(
                orderTail,
                driver.checkpointStore().load(orderProjectorId, order.id)!!.lastProcessedPosition,
            )
            assertEquals(
                productTail,
                driver.checkpointStore().load(productProjectorId, product.id)!!.lastProcessedPosition,
            )
        }

        @Test
        fun `concurrent appends to one context stay visible to a later projector run`() = runBlocking {
            // Many writers to one context serialize on the context lock. The projector then sees every event.
            val streamId = PostgresProjectionTestSupport.createStream(driver, order, count = 1, suffix = "order")
            (1..8).map { index ->
                async(Dispatchers.IO) {
                    var appended = false
                    while (!appended) {
                        try {
                            val version = currentVersion(streamId)
                            PostgresProjectionTestSupport.appendEvents(
                                driver,
                                order,
                                streamId,
                                count = 1,
                                expectedVersion = version
                            )
                            appended = true
                        } catch (_: io.eventmint.eventlog.postgres.PostgresStreamConflict) {
                            // Another writer won this version. Reload and retry.
                        }
                    }
                    index
                }
            }.awaitAll()

            val handled = AtomicInteger(0)
            driver.eventLogEngine(
                PostgresProjectionTestSupport.countingProjector(order, handled, orderProjectorId),
                order.id,
            ).replay()
            assertEquals(9, handled.get())
        }

        @Test
        fun `a second runner of the same projector and context is rejected`() = runBlocking {
            // The run lock is (projectorId, contextId, shard). A second live runner must fail.
            PostgresProjectionTestSupport.createStream(driver, order, count = 1)
            val started = AtomicInteger(0)
            val projector = object : io.eventmint.cqrs.projection.Projector {
                override val definition = ProjectorDefinition(orderProjectorId, order.id, name = "orders")

                override suspend fun project(
                    events: List<ProjectedEvent>,
                ) {
                    started.incrementAndGet()
                    kotlinx.coroutines.delay(300.milliseconds)
                }
            }
            val first = driver.eventLogEngine(projector, order.id, pollInterval = 50.milliseconds)
            val second = driver.eventLogEngine(projector, order.id, pollInterval = 50.milliseconds)
            val running = async(Dispatchers.Default) {
                first.replay()
            }
            PostgresProjectionTestSupport.waitUntil { started.get() > 0 }
            assertFailsWith<PostgresProjectorAlreadyRunningException> {
                second.replay()
            }
            first.stop()
            running.await()
        }

        @Test
        fun `composite primary and foreign projectors catch up their own context logs`() = runBlocking {
            // One context may host many projectors. The foreign entry copies Product into the Order side.
            PostgresProjectionTestSupport.createStream(driver, order, count = 2, suffix = "order")
            PostgresProjectionTestSupport.createStream(driver, product, count = 2, suffix = "product")
            val orderHandled = AtomicInteger(0)
            val productHandled = AtomicInteger(0)
            val orderEngine = driver.eventLogEngine(
                PostgresProjectionTestSupport.countingProjector(order, orderHandled, orderProjectorId),
                order.id,
            )
            val productEngine = driver.eventLogEngine(
                PostgresProjectionTestSupport.countingProjector(product, productHandled, productProjectorId),
                product.id,
            )
            val composite = CompositeProjector(
                definition = ProjectorDefinition(orderProjectorId, order.id, name = "orders-read"),
                entries = listOf(
                    ProjectorEntry(
                        SingleSourceProjector(
                            PostgresProjectionTestSupport.countingProjector(
                                product,
                                productHandled,
                                productProjectorId
                            ),
                            productEngine,
                        ),
                        role = ProjectionRole.FOREIGN,
                        order = 0,
                    ),
                    ProjectorEntry(
                        SingleSourceProjector(
                            PostgresProjectionTestSupport.countingProjector(order, orderHandled, orderProjectorId),
                            orderEngine,
                        ),
                        role = ProjectionRole.PRIMARY,
                        order = 1,
                    ),
                ),
                policy = ProjectorRunPolicy.ORDERED,
            )

            composite.replay()
            assertEquals(2, productHandled.get())
            assertEquals(2, orderHandled.get())
        }

        @Test
        fun `two projectors on one context catch up together`() = runBlocking {
            // Same context, different projector ids: each keeps its own checkpoint and run lock.
            PostgresProjectionTestSupport.createStream(driver, order, count = 3, suffix = "order")
            val firstHandled = AtomicInteger(0)
            val secondHandled = AtomicInteger(0)
            val first = async(Dispatchers.Default) {
                driver.eventLogEngine(
                    PostgresProjectionTestSupport.countingProjector(order, firstHandled, orderProjectorId),
                    order.id,
                ).replay()
            }
            val second = async(Dispatchers.Default) {
                driver.eventLogEngine(
                    PostgresProjectionTestSupport.countingProjector(order, secondHandled, productProjectorId),
                    order.id,
                ).replay()
            }
            first.await()
            second.await()
            assertEquals(3, firstHandled.get())
            assertEquals(3, secondHandled.get())
        }

        @Test
        fun `a live per-context projector stays current while writers append`() = runBlocking {
            // Writers and the live loop run together. The projector must see the create and both later appends.
            val streamId = PostgresProjectionTestSupport.createStream(
                driver,
                order,
                count = 1,
                suffix = "order",
                notify = true,
            )
            val handled = AtomicInteger(0)
            val engine = driver.eventLogEngine(
                PostgresProjectionTestSupport.countingProjector(order, handled, orderProjectorId),
                order.id,
                topic = order.topic,
                pollInterval = 400.milliseconds,
            )
            val running = async(Dispatchers.Default) {
                engine.replay()
                engine.liveSync()
            }
            PostgresProjectionTestSupport.waitUntil { handled.get() == 1 }
            PostgresProjectionTestSupport.appendEvents(
                driver,
                order,
                streamId,
                count = 1,
                expectedVersion = 1,
                notify = true,
            )
            PostgresProjectionTestSupport.appendEvents(
                driver,
                order,
                streamId,
                count = 1,
                expectedVersion = 2,
                notify = true,
            )
            PostgresProjectionTestSupport.waitUntil { handled.get() == 3 }
            engine.stop()
            running.await()
        }
    }

    @Nested
    inner class Global {
        private val driver = PostgresProjectionTestSupport.driver(EventLogTopology.Global)

        @Test
        fun `global writers from two contexts produce one sequence a projector can drain`() = runBlocking {
            // Global writers share one sequence lock. The Order projector still selects only Order events.
            val writes = listOf(order, product, customer).map { context ->
                async(Dispatchers.IO) {
                    PostgresProjectionTestSupport.createStream(driver, context, count = 2, suffix = context.name)
                }
            }
            writes.awaitAll()

            val handled = AtomicInteger(0)
            val projector = object : io.eventmint.cqrs.projection.Projector {
                override val definition = ProjectorDefinition(
                    id = orderProjectorId,
                    contextId = order.id,
                    name = "orders",
                    eventSelector = EventSelector.Types(setOf(order.eventType)),
                )

                override suspend fun project(
                    events: List<ProjectedEvent>,
                ) {
                    handled.addAndGet(events.size)
                }
            }
            driver.eventLogEngine(projector, order.id, topology = EventLogTopology.Global)
                .replay()

            assertEquals(2, handled.get())
            assertEquals(6L, driver.source(order.id, EventLogTopology.Global).lastCursor(projector.definition))
            assertEquals(6L, driver.checkpointStore().load(orderProjectorId, order.id)!!.lastProcessedPosition)
        }

        @Test
        fun `two global projectors of different contexts can run together`() = runBlocking {
            // Different projector ids keep separate checkpoints even though both read the shared log.
            PostgresProjectionTestSupport.createStream(driver, order, count = 2, suffix = "order")
            PostgresProjectionTestSupport.createStream(driver, product, count = 2, suffix = "product")
            val orderHandled = AtomicInteger(0)
            val productHandled = AtomicInteger(0)

            val orderRun = async(Dispatchers.Default) {
                driver.eventLogEngine(
                    typedProjector(order, orderHandled, orderProjectorId),
                    order.id,
                    topology = EventLogTopology.Global,
                ).replay()
            }
            val productRun = async(Dispatchers.Default) {
                driver.eventLogEngine(
                    typedProjector(product, productHandled, productProjectorId),
                    product.id,
                    topology = EventLogTopology.Global,
                ).replay()
            }
            orderRun.await()
            productRun.await()

            assertEquals(2, orderHandled.get())
            assertEquals(2, productHandled.get())
        }

        @Test
        fun `a live global projector wakes when another context write advances the shared tail`() = runBlocking {
            // A global reader must notice writes from every context. The notify is only a hint;
            // the engine re-reads the shared log. pollInterval is long so the wake must come from LISTEN
            // or from a later poll that still sees the new global tail.
            PostgresProjectionTestSupport.createStream(driver, order, count = 1, suffix = "order", notify = true)
            val handled = AtomicInteger(0)
            val engine = driver.eventLogEngine(
                typedProjector(order, handled, orderProjectorId),
                order.id,
                topology = EventLogTopology.Global,
                topic = order.topic,
                pollInterval = 400.milliseconds,
            )
            val running = async(Dispatchers.Default) {
                engine.replay()
                engine.liveSync()
            }
            PostgresProjectionTestSupport.waitUntil { handled.get() == 1 }
            PostgresProjectionTestSupport.appendEvents(
                driver,
                order,
                PostgresProjectionTestSupport.streamId(order, "order"),
                count = 1,
                expectedVersion = 1,
                notify = true,
            )
            PostgresProjectionTestSupport.waitUntil { handled.get() == 2 }
            engine.stop()
            running.await()
        }

        @Test
        fun `a second global runner of the same projector is rejected`() = runBlocking {
            // The run lock is still (projectorId, contextId, shard) on a global log.
            PostgresProjectionTestSupport.createStream(driver, order, count = 1, suffix = "order")
            val started = AtomicInteger(0)
            val projector = object : io.eventmint.cqrs.projection.Projector {
                override val definition = ProjectorDefinition(orderProjectorId, order.id, name = "orders")

                override suspend fun project(
                    events: List<ProjectedEvent>,
                ) {
                    started.incrementAndGet()
                    kotlinx.coroutines.delay(300.milliseconds)
                }
            }
            val first = driver.eventLogEngine(
                projector,
                order.id,
                topology = EventLogTopology.Global,
                pollInterval = 50.milliseconds,
            )
            val second = driver.eventLogEngine(
                projector,
                order.id,
                topology = EventLogTopology.Global,
                pollInterval = 50.milliseconds,
            )
            val running = async(Dispatchers.Default) {
                first.replay()
            }
            PostgresProjectionTestSupport.waitUntil { started.get() > 0 }
            assertFailsWith<PostgresProjectorAlreadyRunningException> {
                second.replay()
            }
            first.stop()
            running.await()
        }

        @Test
        fun `live global projectors of two contexts run together`() = runBlocking {
            // Each projector listens on its own topic. Both must finish catch-up and then see a later append.
            val orderStream = PostgresProjectionTestSupport.createStream(
                driver,
                order,
                count = 1,
                suffix = "order",
                notify = true,
            )
            val productStream = PostgresProjectionTestSupport.createStream(
                driver,
                product,
                count = 1,
                suffix = "product",
                notify = true,
            )
            val orderHandled = AtomicInteger(0)
            val productHandled = AtomicInteger(0)
            val orderEngine = driver.eventLogEngine(
                typedProjector(order, orderHandled, orderProjectorId),
                order.id,
                topology = EventLogTopology.Global,
                topic = order.topic,
                pollInterval = 400.milliseconds,
            )
            val productEngine = driver.eventLogEngine(
                typedProjector(product, productHandled, productProjectorId),
                product.id,
                topology = EventLogTopology.Global,
                topic = product.topic,
                pollInterval = 400.milliseconds,
            )
            val orderRun = async(Dispatchers.Default) {
                orderEngine.replay()
                orderEngine.liveSync()
            }
            val productRun = async(Dispatchers.Default) {
                productEngine.replay()
                productEngine.liveSync()
            }
            PostgresProjectionTestSupport.waitUntil { orderHandled.get() == 1 && productHandled.get() == 1 }
            PostgresProjectionTestSupport.appendEvents(
                driver,
                order,
                orderStream,
                count = 1,
                expectedVersion = 1,
                notify = true,
            )
            PostgresProjectionTestSupport.appendEvents(
                driver,
                product,
                productStream,
                count = 1,
                expectedVersion = 1,
                notify = true,
            )
            PostgresProjectionTestSupport.waitUntil { orderHandled.get() == 2 && productHandled.get() == 2 }
            orderEngine.stop()
            productEngine.stop()
            orderRun.await()
            productRun.await()
        }
    }

    private fun typedProjector(
        context: TestContext,
        handled: AtomicInteger,
        projectorId: ProjectorId,
    ) = object : io.eventmint.cqrs.projection.Projector {
        override val definition = ProjectorDefinition(
            id = projectorId,
            contextId = context.id,
            name = context.streamType.lowercase(),
            eventSelector = EventSelector.Types(setOf(context.eventType)),
        )

        override suspend fun project(
            events: List<ProjectedEvent>,
        ) {
            handled.addAndGet(events.size)
        }
    }

    private fun currentVersion(streamId: String): Long =
        PostgresProjectionTestSupport.db.connection.use { connection ->
            connection.prepareStatement("SELECT version FROM streams WHERE stream_id = ?::uuid").use { statement ->
                statement.setString(1, streamId)
                statement.executeQuery().use { rows ->
                    rows.next()
                    rows.getLong(1)
                }
            }
        }
}
