package io.eventmint.es.postgres

import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.types.ids.EventId
import io.eventmint.domain.aggregate.AggregateAlreadyExists
import io.eventmint.domain.aggregate.AggregateNotFound
import io.eventmint.domain.aggregate.AggregateOutOfDate
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.exception.AmbiguousCommitException
import io.eventmint.eventlog.postgres.PostgresTestDatabase
import io.eventmint.eventlog.postgres.TestContext
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import org.junit.jupiter.api.Nested
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.SQLException
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class PostgresEventStoreTest {
    private val db = PostgresTestDatabase.dataSource
    private val order = TestContext.Order
    private val store = PostgresEventStore(
        dataSource = db,
        createdBy = PostgresCreatedByResolver.constant(order.createdBy),
        topology = EventLogTopology.PerContext,
    )

    private object OrderType : AggregateType {
        override fun name(): String = "Order"
    }

    @BeforeTest
    fun clearEventLog() {
        db.connection.use { connection ->
            connection.createStatement().use { it.execute("TRUNCATE streams, events, audits, event_log_counters") }
        }
    }

    @Nested
    inner class CreateAndLoad {
        @Test
        fun `createStream writes the stream and events, then load returns them in position order`() {
            val id = AggregateId.randomId()
            val first = encoded("OrderPlaced", """{"n":1}""")
            val second = encoded("OrderPriced", """{"n":2}""")

            val created = store.createStream(id, OrderType, listOf(first, second), Clock.System.now())

            assertEquals(2L, created.newAggregateVersion)
            assertEquals(listOf(first.id, second.id), created.appendedEvents.map { it.id })
            assertTrue(created.appendedEvents[0].position < created.appendedEvents[1].position)

            val stream = assertNotNull(store.loadStream(id, OrderType))
            assertEquals(id, stream.id)
            assertEquals("Order", stream.type.name())
            assertEquals(2L, stream.version)

            val events = store.loadEvents(id, OrderType)
            assertEquals(listOf("OrderPlaced", "OrderPriced"), events.map { it.type })
            assertEquals(listOf(first.id, second.id), events.map { it.id })
            assertEquals(id, events[0].streamId)
            assertEquals(order.id, events[0].contextId)
        }

        @Test
        fun `loadStream returns null when the aggregate does not exist`() {
            assertNull(store.loadStream(AggregateId.randomId(), OrderType))
            assertEquals(emptyList(), store.loadEvents(AggregateId.randomId(), OrderType))
        }

        @Test
        fun `createStream rejects a second create of the same id`() {
            val id = AggregateId.randomId()
            store.createStream(id, OrderType, listOf(encoded("OrderPlaced")), Clock.System.now())

            val error = assertFailsWith<AggregateAlreadyExists> {
                store.createStream(id, OrderType, listOf(encoded("OrderPlaced")), Clock.System.now())
            }
            assertEquals(id, error.id)
        }

        @Test
        fun `createStream resolves a lost commit acknowledgement when every event id is present`() {
            val id = AggregateId.randomId()
            val resolvingStore =
                PostgresEventStore(
                    dataSource = LostAckThenResolveDataSource(db),
                    createdBy = PostgresCreatedByResolver.constant(order.createdBy),
                )
            val placed = encoded("OrderPlaced")

            val created = resolvingStore.createStream(id, OrderType, listOf(placed), Clock.System.now())

            assertEquals(1L, created.newAggregateVersion)
            assertEquals(placed.id, created.appendedEvents.single().id)
            assertEquals(1, store.loadEvents(id, OrderType).size)
        }

        @Test
        fun `createStream maps an unresolved commit acknowledgement to AmbiguousCommitException`() {
            val id = AggregateId.randomId()
            val failingStore =
                PostgresEventStore(
                    dataSource = LookupFailingAfterCommitDataSource(db),
                    createdBy = PostgresCreatedByResolver.constant(order.createdBy),
                )
            val placed = encoded("OrderPlaced")

            val error =
                assertFailsWith<AmbiguousCommitException> {
                    failingStore.createStream(id, OrderType, listOf(placed), Clock.System.now())
                }

            assertEquals(listOf(placed.id), error.eventIds)
            assertEquals(1, store.loadEvents(id, OrderType).size)
        }
    }

    @Nested
    inner class Append {
        @Test
        fun `append advances the version when the expected version matches`() {
            val id = AggregateId.randomId()
            store.createStream(id, OrderType, listOf(encoded("OrderPlaced")), Clock.System.now())
            val priced = encoded("OrderPriced")

            val appended = store.append(
                aggregateId = id,
                aggregateType = OrderType,
                expectedAggregateVersion = 1L,
                encodedEvents = listOf(priced),
                occurredAt = Clock.System.now(),
            )

            assertEquals(2L, appended.newAggregateVersion)
            assertEquals(priced.id, appended.appendedEvents.single().id)
            assertEquals(2L, store.loadStream(id, OrderType)?.version)
            assertEquals(listOf("OrderPlaced", "OrderPriced"), store.loadEvents(id, OrderType).map { it.type })
        }

        @Test
        fun `append throws AggregateOutOfDate when another writer moved the stream`() {
            val id = AggregateId.randomId()
            store.createStream(id, OrderType, listOf(encoded("OrderPlaced")), Clock.System.now())

            val error = assertFailsWith<AggregateOutOfDate> {
                store.append(
                    aggregateId = id,
                    aggregateType = OrderType,
                    expectedAggregateVersion = 0L,
                    encodedEvents = listOf(encoded("OrderPriced")),
                    occurredAt = Clock.System.now(),
                )
            }
            assertEquals(id, error.id)
            assertEquals(0L, error.expectedVersion)
            assertEquals(1L, error.actualVersion)
        }

        @Test
        fun `append maps an unresolved commit acknowledgement to AmbiguousCommitException`() {
            val id = AggregateId.randomId()
            store.createStream(id, OrderType, listOf(encoded("OrderPlaced")), Clock.System.now())
            val failingLookup = LookupFailingAfterCommitDataSource(db)
            val failingStore =
                PostgresEventStore(
                    dataSource = failingLookup,
                    createdBy = PostgresCreatedByResolver.constant(order.createdBy),
                )
            val priced = encoded("OrderPriced")

            val error =
                assertFailsWith<AmbiguousCommitException> {
                    failingStore.append(
                        aggregateId = id,
                        aggregateType = OrderType,
                        expectedAggregateVersion = 1L,
                        encodedEvents = listOf(priced),
                        occurredAt = Clock.System.now(),
                    )
                }

            assertEquals(listOf(priced.id), error.eventIds)
            assertEquals(2, store.loadEvents(id, OrderType).size)
        }

        @Test
        fun `append resolves a lost commit acknowledgement when every event id is present`() {
            val id = AggregateId.randomId()
            store.createStream(id, OrderType, listOf(encoded("OrderPlaced")), Clock.System.now())
            val resolvingStore =
                PostgresEventStore(
                    dataSource = LostAckThenResolveDataSource(db),
                    createdBy = PostgresCreatedByResolver.constant(order.createdBy),
                )
            val priced = encoded("OrderPriced")

            val appended =
                resolvingStore.append(
                    aggregateId = id,
                    aggregateType = OrderType,
                    expectedAggregateVersion = 1L,
                    encodedEvents = listOf(priced),
                    occurredAt = Clock.System.now(),
                )

            assertEquals(2L, appended.newAggregateVersion)
            assertEquals(priced.id, appended.appendedEvents.single().id)
            assertEquals(listOf("OrderPlaced", "OrderPriced"), store.loadEvents(id, OrderType).map { it.type })
        }

        @Test
        fun `append throws AggregateNotFound when the stream was never created`() {
            val id = AggregateId.randomId()
            val error = assertFailsWith<AggregateNotFound> {
                store.append(
                    aggregateId = id,
                    aggregateType = OrderType,
                    expectedAggregateVersion = 0L,
                    encodedEvents = listOf(encoded("OrderPriced")),
                    occurredAt = Clock.System.now(),
                )
            }
            assertEquals(id, error.id)
        }

        @Test
        fun `append increases version by the event count`() {
            val id = AggregateId.randomId()
            store.createStream(id, OrderType, listOf(encoded("OrderPlaced")), Clock.System.now())
            val priced = encoded("OrderPriced")
            store.append(id, OrderType, 1L, listOf(priced), Clock.System.now())

            val stream = assertNotNull(store.loadStream(id, OrderType))
            assertEquals(2L, stream.version)
            assertEquals(priced.id, store.loadStreamEvent(id, OrderType, priced.id)?.id)
        }
    }

    @Nested
    inner class PositionReads {
        @Test
        fun `loadEventsAfterPosition returns later rows`() {
            val id = AggregateId.randomId()
            val placed = encoded("OrderPlaced")
            store.createStream(id, OrderType, listOf(placed), Clock.System.now())
            val priced = encoded("OrderPriced")
            store.append(id, OrderType, 1L, listOf(priced), Clock.System.now())

            val afterPlaced =
                store.loadEventsAfterPosition(id, OrderType, store.loadEvents(id, OrderType).first().position)
            assertEquals(listOf("OrderPriced"), afterPlaced.map { it.type })
        }

        @Test
        fun `loadEventsPage pages stream history by position`() {
            val id = AggregateId.randomId()
            val placed = encoded("OrderPlaced")
            store.createStream(id, OrderType, listOf(placed), Clock.System.now())
            val priced = encoded("OrderPriced")
            store.append(id, OrderType, 1L, listOf(priced), Clock.System.now())
            val shipped = encoded("OrderShipped")
            store.append(id, OrderType, 2L, listOf(shipped), Clock.System.now())

            val page1 = store.loadEventsPage(id, OrderType, limit = 2)
            assertEquals(listOf("OrderPlaced", "OrderPriced"), page1.items.map { it.type })
            assertEquals(page1.items.last().position, page1.nextCursor)

            val page2 = store.loadEventsPage(id, OrderType, limit = 2, after = page1.nextCursor)
            assertEquals(listOf("OrderShipped"), page2.items.map { it.type })
            assertNull(page2.nextCursor)

            assertFailsWith<IllegalArgumentException> {
                store.loadEventsPage(id, OrderType, limit = 0)
            }
        }
    }

    @Nested
    inner class Validation {
        @Test
        fun `ids stored as uuid must be uuid strings`() {
            val error = assertFailsWith<IllegalArgumentException> {
                store.loadStream(AggregateId("not-a-uuid"), OrderType)
            }
            assertTrue(error.message!!.contains("aggregateId"))
        }
    }

    private fun encoded(
        type: String,
        payload: String = "{}",
    ): EncodedEvent =
        EncodedEvent(
            contextId = order.id,
            id = EventId(UUID.randomUUID()),
            type = type,
            occurredAt = Instant.parse("2026-01-02T03:04:05Z"),
            payload = payload,
            metadata = "{}",
        )
}

private class LostAckThenResolveDataSource(
    private val delegate: javax.sql.DataSource,
) : javax.sql.DataSource by delegate {
    override fun getConnection(): Connection {
        val connection = delegate.connection
        return Proxy.newProxyInstance(
            Connection::class.java.classLoader,
            arrayOf(Connection::class.java),
        ) { _, method, args ->
            if (method.name == "commit") {
                if (args == null) method.invoke(connection) else method.invoke(connection, *args)
                throw SQLException("lost commit acknowledgement")
            }
            try {
                if (args == null) method.invoke(connection) else method.invoke(connection, *args)
            } catch (error: InvocationTargetException) {
                throw error.cause ?: error
            }
        } as Connection
    }
}

private class LookupFailingAfterCommitDataSource(
    private val delegate: javax.sql.DataSource,
) : javax.sql.DataSource by delegate {
    private val connections = AtomicInteger()

    override fun getConnection(): Connection {
        if (connections.incrementAndGet() > 1) {
            throw SQLException("lookup connection failed")
        }
        val connection = delegate.connection
        return Proxy.newProxyInstance(
            Connection::class.java.classLoader,
            arrayOf(Connection::class.java),
        ) { _, method, args ->
            if (method.name == "commit") {
                if (args == null) method.invoke(connection) else method.invoke(connection, *args)
                throw SQLException("lost commit acknowledgement")
            }
            try {
                if (args == null) method.invoke(connection) else method.invoke(connection, *args)
            } catch (error: InvocationTargetException) {
                throw error.cause ?: error
            }
        } as Connection
    }
}
