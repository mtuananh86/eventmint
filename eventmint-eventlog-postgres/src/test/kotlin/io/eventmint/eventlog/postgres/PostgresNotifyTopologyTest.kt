package io.eventmint.eventlog.postgres

import io.eventmint.core.event.EventLogTopology
import org.junit.jupiter.api.Nested
import java.time.Instant
import java.util.UUID
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

/**
 * Real Postgres `LISTEN`/`NOTIFY` after a committed write.
 * Each topology has its own group because the write lock and notify still fire on that log.
 */
class PostgresNotifyTopologyTest {
    private val db = PostgresTestDatabase.dataSource

    @BeforeTest
    fun clearLog() {
        db.connection.use { connection ->
            connection.createStatement().use {
                it.execute(
                    "TRUNCATE streams, events, audits, event_log_counters; " +
                        "ALTER SEQUENCE events_position_seq RESTART WITH 1",
                )
            }
        }
    }

    @Nested
    inner class PerContext {
        private val topology = EventLogTopology.PerContext

        @Test
        fun `create with a topic notifies the last assigned position`() {
            // A per-context create commits, then LISTEN receives the last position as text.
            val context = TestContext.Order
            JdbcPostgresNotificationPoll(db, context.topic).use { poll ->
                val position = create(context, topology, count = 2)
                val payloads = poll.poll(5_000)
                assertEquals(listOf(position.toString()), payloads)
            }
        }

        @Test
        fun `append with a topic notifies after the new events commit`() {
            // Append must notify the position of the last appended event, not the create position.
            val context = TestContext.Product
            val streamId = newId()
            create(context, topology, count = 1, streamId = streamId)
            JdbcPostgresNotificationPoll(db, context.topic).use { poll ->
                val last = append(context, topology, streamId, expectedVersion = 1, count = 2)
                val payloads = poll.poll(5_000)
                assertEquals(listOf(last.toString()), payloads)
            }
        }

        @Test
        fun `a write with no topic does not notify a listener`() {
            // Writers skip pg_notify when notifyTopic is null. The poll then times out empty.
            val context = TestContext.Customer
            JdbcPostgresNotificationPoll(db, context.topic).use { poll ->
                create(context, topology, count = 1, notify = false)
                assertNull(poll.poll(300))
            }
        }

        @Test
        fun `contexts keep independent notify channels`() {
            // Order writes must not wake a Product listener. Each TestContext has its own channel.
            val order = TestContext.Order
            val product = TestContext.Product
            JdbcPostgresNotificationPoll(db, product.topic).use { productPoll ->
                val orderPosition = create(order, topology, count = 1)
                assertNull(productPoll.poll(300))
                val productPosition = create(product, topology, count = 1)
                val payloads = productPoll.poll(5_000)
                assertEquals(listOf(productPosition.toString()), payloads)
                assertEquals(1L, orderPosition)
                assertEquals(2L, productPosition)
            }
        }
    }

    @Nested
    inner class Global {
        private val topology = EventLogTopology.Global

        @Test
        fun `create with a topic notifies the last assigned global position`() {
            // Global writes still notify the context channel with the shared sequence position.
            val context = TestContext.Business
            JdbcPostgresNotificationPoll(db, context.topic).use { poll ->
                val position = create(context, topology, count = 2)
                val payloads = poll.poll(5_000)
                assertEquals(listOf(position.toString()), payloads)
            }
        }

        @Test
        fun `writes from two contexts share one position sequence and notify their own channels`() {
            // Global positions increase across contexts. Each context still notifies only its channel.
            val order = TestContext.Order
            val payment = TestContext.Payment
            JdbcPostgresNotificationPoll(db, order.topic).use { orderPoll ->
                JdbcPostgresNotificationPoll(db, payment.topic).use { paymentPoll ->
                    val orderPosition = create(order, topology, count = 1)
                    val paymentPosition = create(payment, topology, count = 1)
                    assertEquals(listOf(orderPosition.toString()), orderPoll.poll(5_000))
                    assertEquals(listOf(paymentPosition.toString()), paymentPoll.poll(5_000))
                    assertEquals(1L, orderPosition)
                    assertEquals(2L, paymentPosition)
                }
            }
        }

        @Test
        fun `append notifies the global position after commit`() {
            val context = TestContext.Inventory
            val streamId = newId()
            create(context, topology, count = 1, streamId = streamId)
            JdbcPostgresNotificationPoll(db, context.topic).use { poll ->
                val last = append(context, topology, streamId, expectedVersion = 1, count = 1)
                assertEquals(listOf(last.toString()), poll.poll(5_000))
            }
        }
    }

    private fun create(
        context: TestContext,
        topology: EventLogTopology,
        count: Int,
        streamId: String = newId(),
        notify: Boolean = true,
    ): Long {
        val result = PostgresStreamCreator(db, topology).create(
            PostgresNewStream(
                contextId = context.id,
                streamId = streamId,
                streamType = context.streamType,
                events = events(context, count),
                notifyTopic = if (notify) context.topic else null,
            ),
        )
        return result.positions.last()
    }

    private fun append(
        context: TestContext,
        topology: EventLogTopology,
        streamId: String,
        expectedVersion: Long,
        count: Int,
    ): Long {
        val result = PostgresEventAppender(db, topology).append(
            PostgresEventAppend(
                contextId = context.id,
                streamId = streamId,
                streamType = context.streamType,
                expectedStreamVersion = expectedVersion,
                events = events(context, count),
                notifyTopic = context.topic,
            ),
        )
        return result.positions.last()
    }

    private fun events(context: TestContext, count: Int) =
        (1..count).map { index ->
            PostgresNewEvent(
                eventId = UUID.randomUUID().toString(),
                type = context.eventType,
                occurredAt = Instant.now(),
                payload = """{"n":$index}""",
                createdBy = context.createdBy,
            )
        }

    private fun newId(): String = UUID.randomUUID().toString()
}
